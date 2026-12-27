// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which thread runs an actor on an execution context that was given to the
//! system and runs its tasks on the stack of the caller (#2992).

use fraktor_actor_port::ExecutionFailure;
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const WAIT: Duration = Duration::from_secs(10);

fn dilated_wait() -> Duration {
  TestTimeFactor::from_env().dilated(WAIT)
}

thread_local! {
  /// How many tasks of the context are on the stack of this thread.
  static HEIGHT: Cell<usize> = const { Cell::new(0) };
}

/// Runs each task on the stack of its caller, and notes how high the tasks
/// pile up there.
#[derive(Default)]
struct CallersStack {
  running: AtomicUsize,
  highest: AtomicUsize,
}

impl TaskExecutor for CallersStack {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.running.fetch_add(1, Ordering::SeqCst);
    let height = HEIGHT.get() + 1;
    HEIGHT.set(height);
    self.highest.fetch_max(height, Ordering::SeqCst);
    task();
    HEIGHT.set(height - 1);
    self.running.fetch_sub(1, Ordering::SeqCst);
    Ok(())
  }
}

/// What a message has an actor do.
enum Job {
  /// Say which thread runs it.
  Report,
  /// Say so, and then wait until the test lets it go on.
  Block,
  /// Send itself this many jobs one after another, and then `Report` to another actor.
  Chain(usize, ActorRef),
}

struct Worker {
  reports: Sender<ThreadId>,
  release: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Job>().expect("only jobs are sent") {
      | Job::Chain(0, last) => context.tell(last, Job::Report),
      | Job::Chain(left, last) => context.tell(&context.self_ref(), Job::Chain(left - 1, last.clone())),
      | Job::Report => self.reports.send(thread::current().id()).unwrap(),
      | Job::Block => {
        self.reports.send(thread::current().id()).unwrap();
        self.release.lock().unwrap().recv_timeout(dilated_wait()).expect("the test lets the actor go on");
      },
    }
    Ok(())
  }
}

/// An idle actor, where it reports to, and what lets it go on when it blocks.
struct Seat {
  actor: ActorRef,
  reports: Receiver<ThreadId>,
  release: Sender<()>,
}

struct Stage {
  system: ActorSystem,
  stack: Arc<CallersStack>,
}

impl Stage {
  fn new(name: &str) -> Self {
    let stack = Arc::new(CallersStack::default());
    let context = BootstrapSetup::new().with_default_execution_context(Arc::clone(&stack) as Arc<dyn TaskExecutor>);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(context);
    Self { system: ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup), stack }
  }

  /// Starts an actor and waits until it is idle: the thread that starts it may
  /// still be in its first run when it answers.
  fn seat(&mut self) -> Seat {
    let (reports, received) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let released = Arc::new(Mutex::new(released));
    let props = Props::new(move || Worker { reports: reports.clone(), release: Arc::clone(&released) });
    let actor = self.system.actor_of(props);
    actor.tell(Job::Report, self.system.dead_letters());
    received.recv_timeout(dilated_wait()).expect("the actor started");
    let deadline = Instant::now() + dilated_wait();
    while self.stack.running.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
      thread::yield_now();
    }
    assert_eq!(self.stack.running.load(Ordering::SeqCst), 0, "the run that answered is over");
    Seat { actor, reports: received, release }
  }

  /// Has another thread send to `seat` and stay inside the actor.
  fn block(&self, seat: &Seat) -> thread::JoinHandle<ThreadId> {
    let (actor, sender) = (seat.actor.clone(), self.system.dead_letters());
    let caller = thread::spawn(move || {
      actor.tell(Job::Block, sender);
      thread::current().id()
    });
    assert_eq!(seat.reports.recv_timeout(dilated_wait()), Ok(caller.thread().id()), "the other thread is inside");
    caller
  }
}

/// Pekko hands each run to the context on the thread that sends
/// (`AbstractDispatcher.scala:618`): a blocked actor holds up its own sender,
/// and nobody else.
#[test]
fn a_message_runs_on_its_sender_while_another_thread_is_inside_an_actor() {
  let mut stage = Stage::new("GivenContextTwoCallers");
  let (busy, other) = (stage.seat(), stage.seat());
  let caller = stage.block(&busy);
  other.actor.tell(Job::Report, stage.system.dead_letters());
  let ran_at_return = other.reports.try_recv();
  busy.release.send(()).unwrap();
  caller.join().unwrap();
  assert_eq!(ran_at_return, Ok(thread::current().id()), "the message ran on its sender before `tell` returned");
}

/// What an actor sends from inside runs after it on the same thread
/// (`BatchingExecutor.scala:138-148`), so a long chain does not pile up on the
/// stack, also while another thread is inside an actor.
#[test]
fn runs_that_an_actor_causes_do_not_nest_while_another_thread_is_inside_an_actor() {
  let mut stage = Stage::new("GivenContextNoNesting");
  let (busy, first, last) = (stage.seat(), stage.seat(), stage.seat());
  let caller = stage.block(&busy);
  stage.stack.highest.store(0, Ordering::SeqCst);
  first.actor.tell(Job::Chain(100_000, last.actor.clone()), stage.system.dead_letters());
  let (ran_at_return, highest) = (last.reports.try_recv(), stage.stack.highest.load(Ordering::SeqCst));
  busy.release.send(()).unwrap();
  caller.join().unwrap();
  assert_eq!(ran_at_return, Ok(thread::current().id()), "the whole chain ran on its sender before `tell` returned");
  assert_eq!(highest, 1, "no run began inside another one");
}
