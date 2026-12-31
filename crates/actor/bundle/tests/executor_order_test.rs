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

//! What the executor of a dispatcher may decide, and what it may not (#105).
//!
//! Each run of a mailbox is one task of the executor, so the executor decides
//! which of the waiting actors goes first. The messages of one sender to one
//! actor keep their order all the same, and an actor gets its run although
//! other actors keep waking each other.
//!
//! How long an actor waits is counted in the runs of the others, so the load
//! of the machine does not matter.

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{channel, Sender},
    Arc, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestKitSettings;
use tokio::runtime::{Builder, Handle, Runtime};

/// The dispatcher of the executor under test. The actors of the system itself
/// run on others, because a run of theirs would count as one more task that
/// waits for the executor (#3838).
const UNDER_TEST: &str = "executor-under-test";
const LIMIT: Duration = Duration::from_secs(20);
/// How many runs the two busy actors have together.
const RUNS: usize = 20_000;
/// After how many of them one wakes the third actor.
const WAKES: usize = 1_000;

/// Runs each task as a task of a Tokio runtime.
#[derive(Clone)]
struct OnTokio {
  runtime: Handle,
  closed: Arc<AtomicBool>,
}

impl DispatcherExecutor for OnTokio {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.closed.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task).into());
    }
    drop(self.runtime.spawn(async move { task.run() }));
    Ok(())
  }

  fn shutdown(&self) {
    self.closed.store(true, Ordering::Release);
  }
}

impl DispatcherExecutorFactory for OnTokio {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Runs the last task first, on one thread. Such an executor starves.
#[derive(Clone, Default)]
struct LastFirst(Arc<(Mutex<Tasks>, Condvar)>);

#[derive(Default)]
struct Tasks {
  waiting: Vec<Runnable>,
  closed: bool,
}

impl DispatcherExecutor for LastFirst {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let mut tasks = self.0 .0.lock().unwrap();
    if tasks.closed {
      return Err(RejectedExecution::new(task).into());
    }
    tasks.waiting.push(task);
    self.0 .1.notify_one();
    Ok(())
  }

  fn shutdown(&self) {
    self.0 .0.lock().unwrap().closed = true;
    self.0 .1.notify_one();
  }
}

impl DispatcherExecutorFactory for LastFirst {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    let shared = Arc::clone(&self.0);
    thread::spawn(move || loop {
      let (tasks, changed) = &*shared;
      let mut tasks = changed.wait_while(tasks.lock().unwrap(), |t| t.waiting.is_empty() && !t.closed).unwrap();
      let Some(task) = tasks.waiting.pop() else { return };
      drop(tasks);
      task.run();
    });
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

fn fork_join(threads: usize) -> Arc<dyn DispatcherExecutorFactory> {
  Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).expect("a thread")))
}

fn tokio(threads: usize) -> (Runtime, Arc<dyn DispatcherExecutorFactory>) {
  let runtime = Builder::new_multi_thread().worker_threads(threads).build().expect("a Tokio runtime");
  let executor = OnTokio { runtime: runtime.handle().clone(), closed: Arc::default() };
  (runtime, Arc::new(executor))
}

/// A system with `executor` for the actors of `props`, which are the only ones
/// that use it.
fn system_on(executor: Arc<dyn DispatcherExecutorFactory>, props: Props) -> (ActorSystem, ActorRef) {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, fork_join(1), Throughput::new(5))
    .with_executor(UNDER_TEST, executor, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ExecutorOrder", Arc::new(ChannelBoundary::new()), setup);
  let actor = system.actor_of(props.with_dispatcher(UNDER_TEST));
  (system, actor)
}

/// Who wakes the third actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Waker {
  /// The worker, from inside the run of a busy actor.
  Worker,
  /// Another thread, while the worker is in the run of a busy actor.
  OtherThread,
}

/// Wakes the third actor after this many runs of the busy ones.
struct Wake {
  waker: Waker,
  at: usize,
}

/// One of two actors that wake each other without a pause.
struct Busy {
  runs: Arc<AtomicUsize>,
  third: ActorRef,
}

impl Actor for Busy {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let at = self.runs.fetch_add(1, Ordering::Relaxed) + 1;
    if at.is_multiple_of(WAKES) {
      let (third, sender) = (&self.third, ctx.self_ref());
      if (at / WAKES).is_multiple_of(2) {
        third.tell(Wake { waker: Waker::Worker, at }, sender);
      } else {
        thread::scope(|scope| {
          scope.spawn(|| third.tell(Wake { waker: Waker::OtherThread, at }, sender));
        });
      }
    }
    if at < RUNS {
      ctx.sender().tell("next", ctx.self_ref());
    }
    Ok(())
  }
}

/// The third actor, which reports how many runs of the busy ones it waited.
struct Third {
  runs: Arc<AtomicUsize>,
  waited: Sender<(Waker, usize)>,
}

impl Actor for Third {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let wake = message.downcast_ref::<Wake>().expect("only the busy actors send");
    self.waited.send((wake.waker, self.runs.load(Ordering::Relaxed) - wake.at)).expect("the test counts");
    Ok(())
  }
}

/// Creates the other three and starts the busy ones, all in its own first run.
/// So the worker submits every task of theirs, and none from outside waits
/// ahead of the third actor when another thread wakes it.
struct Parent {
  runs: Arc<AtomicUsize>,
  waited: Sender<(Waker, usize)>,
}

impl Actor for Parent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (runs, waited) = (Arc::clone(&self.runs), self.waited.clone());
    let third = Props::new(move || Third { runs: Arc::clone(&runs), waited: waited.clone() });
    let third = ctx.actor_of_anonymous(third.with_dispatcher(UNDER_TEST));
    let runs = Arc::clone(&self.runs);
    let busy = Props::new(move || Busy { runs: Arc::clone(&runs), third: third.clone() }).with_dispatcher(UNDER_TEST);
    let (one, other) = (ctx.actor_of_anonymous(busy.clone()), ctx.actor_of_anonymous(busy));
    one.tell("next", other);
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Returns the most runs of the busy actors that an actor waited after each
/// waker had woken it. `executor` has one worker, so runs do not overlap.
fn longest_waits(executor: Arc<dyn DispatcherExecutorFactory>) -> [(Waker, usize); 2] {
  let runs = Arc::new(AtomicUsize::new(0));
  let (waited, waits) = channel();
  let parent = Props::new(move || Parent { runs: Arc::clone(&runs), waited: waited.clone() });
  let (system, _parent) = system_on(executor, parent);

  let limit = TestKitSettings::from_system(&system).dilated(LIMIT);
  let waits: Vec<_> = (0..RUNS / WAKES).map(|_| waits.recv_timeout(limit).expect("each wake gets a run")).collect();
  [Waker::Worker, Waker::OtherThread].map(|waker| {
    let of_waker = waits.iter().filter(|wait| wait.0 == waker).map(|wait| wait.1);
    (waker, of_waker.max().expect("each waker wakes"))
  })
}

#[test]
fn an_actor_waits_at_most_three_runs_on_a_fork_join_pool() {
  for (waker, runs) in longest_waits(fork_join(1)) {
    assert!(runs <= 3, "an actor woken by {waker:?} waited {runs} runs");
  }
}

// A Tokio worker runs the task it woke last first, but only three times in a
// row, and it looks for tasks of other threads after at most 127 of its own.
#[test]
fn an_actor_waits_for_a_bounded_number_of_runs_on_tokio() {
  let (_runtime, executor) = tokio(1);
  for (waker, runs) in longest_waits(executor) {
    let bound = if waker == Waker::Worker { 3 } else { 127 * 4 };
    assert!(runs <= bound, "an actor woken by {waker:?} waited {runs} runs");
  }
}

// The count above is worth something only if it shows an executor that starves.
#[test]
fn the_count_shows_an_executor_that_starves() {
  for (waker, runs) in longest_waits(Arc::new(LastFirst::default())) {
    assert!(runs > RUNS / 2, "an actor woken by {waker:?} waited only {runs} runs");
  }
}

const SENDERS: usize = 4;
const PER_SENDER: usize = 2_000;

struct Collector(Sender<(usize, usize)>);

impl Actor for Collector {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.send(*message.downcast_ref().expect("a numbered message")).expect("the test collects");
    Ok(())
  }
}

fn each_sender_keeps_its_order(executor: Arc<dyn DispatcherExecutorFactory>) {
  let (seen, received) = channel();
  let (system, collector) = system_on(executor, Props::new(move || Collector(seen.clone())));
  let dead_letters = system.dead_letters();
  let limit = TestKitSettings::from_system(&system).dilated(LIMIT);
  thread::scope(|scope| {
    for sender in 0..SENDERS {
      let (collector, dead_letters) = (&collector, &dead_letters);
      scope.spawn(move || (0..PER_SENDER).for_each(|n| collector.tell((sender, n), dead_letters.clone())));
    }
  });
  let mut next = [0; SENDERS];
  for _ in 0..SENDERS * PER_SENDER {
    let (sender, n) = received.recv_timeout(limit).expect("every message reaches the actor");
    assert_eq!(n, next[sender], "the messages of sender {sender} change their order");
    next[sender] += 1;
  }
}

#[test]
fn each_sender_keeps_its_order_on_a_fork_join_pool() {
  each_sender_keeps_its_order(fork_join(2));
}

#[test]
fn each_sender_keeps_its_order_on_tokio() {
  let (_runtime, executor) = tokio(2);
  each_sender_keeps_its_order(executor);
}
