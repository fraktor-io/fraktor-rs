// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The way of an ask's outcome to the actor that asked (#2682).
//!
//! `ActorContextImpl.ask` pipes the future of the ask to its own actor
//! (`ActorContextImpl.scala:230-234`), and the callback of `pipeToSelf` runs on
//! `ExecutionContext.parasitic` (`:281-283`). So the thread that completes the
//! ask sends the outcome to the actor, and neither another actor nor a tick of
//! the scheduler is on the way. The clock of these systems stands still: an
//! outcome that needs a tick never arrives.

use std::{
  panic::panic_any,
  sync::{mpsc, Arc, Mutex},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{InlineTaskExecutor, TaskExecutor},
    setup::{ActorSystemSetup, BootstrapSetup},
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  routing::TimeoutException,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime, TestException};

/// Longer than any of these tests, so that only a reply ends the ask.
const TIMEOUT: Duration = Duration::from_secs(60);

/// The setup of a system whose clock stands still.
fn standing_still() -> ActorSystemSetup {
  ManualTime::config().with_setup(std_dispatcher_prerequisites())
}

/// A kit whose default dispatcher runs its mailboxes on `context`.
fn on_a_given_context(name: &str, context: impl TaskExecutor + 'static) -> ActorTestKit {
  let context = BootstrapSetup::new().with_default_execution_context(Arc::new(context));
  ActorTestKit::with_setup(name, standing_still().with_setup(context))
}

/// Runs each task on one thread of its own that overtakes the caller, as a
/// thread of a pool may do at any time: a caller on another thread gets back
/// from `execute` once the task has run.
#[derive(Clone)]
struct Overtaking {
  tasks: mpsc::Sender<(Runnable, mpsc::Sender<()>)>,
  worker: ThreadId,
}

impl Overtaking {
  fn new() -> Self {
    let (tasks, queued) = mpsc::channel::<(Runnable, mpsc::Sender<()>)>();
    let worker = thread::spawn(move || {
      for (task, done) in queued {
        task.run();
        done.send(()).unwrap_or_default();
      }
    });
    Self { tasks, worker: worker.thread().id() }
  }
}

impl DispatcherExecutor for Overtaking {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    let (done, ran) = mpsc::channel();
    self.tasks.send((task, done)).expect("the worker runs while its executor lives");
    if thread::current().id() != self.worker {
      ran.recv().expect("the task ran");
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Overtaking {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

fn outcome(result: Result<u32, TimeoutException>) -> String {
  match result {
    | Ok(reply) => format!("reply {reply}"),
    | Err(error) => error.message().to_owned(),
  }
}

/// An actor that asks `target` once and tells `probe` each outcome it gets.
fn asker(target: &ActorRef<ActorRef<u32>>, probe: &TestProbe<String>) -> Behavior<String> {
  let (target, outcomes) = (target.clone(), probe.actor_ref().clone());
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask(&target, TIMEOUT, |reply_to| reply_to, outcome);
    let outcomes = outcomes.clone();
    Behaviors::receive_message(move |outcome| {
      outcomes.tell(outcome);
      Behaviors::same()
    })
  })
}

/// Checks that a reply reaches the asker although nothing moves the clock.
fn assert_a_reply_needs_no_tick(kit: &ActorTestKit) {
  let asked = kit.create_test_probe::<ActorRef<u32>>();
  let outcomes = kit.create_test_probe::<String>();
  kit.spawn(asker(asked.actor_ref(), &outcomes));

  asked.receive_message().tell(7);

  outcomes.expect_message("reply 7".to_owned());
}

#[test]
fn a_reply_needs_no_tick_on_a_context_that_runs_tasks_on_the_stack_of_the_caller() {
  assert_a_reply_needs_no_tick(&on_a_given_context("AskOnTheCallersStack", InlineTaskExecutor));
}

#[test]
fn a_reply_needs_no_tick_on_the_calling_thread_dispatcher() {
  let default = DispatcherConfig { id: DEFAULT_DISPATCHER_ID.into(), kind: DispatcherKind::CallingThread };
  let setup = standing_still().with_setup(Dispatchers::new(vec![default]));
  assert_a_reply_needs_no_tick(&ActorTestKit::with_setup("AskOnTheCallingThread", setup));
}

#[test]
fn a_reply_needs_no_tick_when_a_thread_of_the_dispatcher_overtakes_the_sender() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(Overtaking::new()), Throughput::new(5));
  let setup = standing_still().with_setup(dispatchers);
  assert_a_reply_needs_no_tick(&ActorTestKit::with_setup("AskOvertaken", setup));
}

// On `pekko-actor-typed_2.13` 2.0.0 with an `ExecutionContext` of
// `Runnable::run`, the actor has the result when `complete` returns.
#[test]
fn the_asker_has_the_outcome_when_the_reply_returns() {
  let kit = on_a_given_context("AskBeforeTheReplyReturns", InlineTaskExecutor);
  let asked = kit.create_test_probe::<ActorRef<u32>>();
  let outcomes = Arc::new(Mutex::new(Vec::new()));
  let (target, recorded) = (asked.actor_ref().clone(), Arc::clone(&outcomes));
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    ctx.ask(&target, TIMEOUT, |reply_to| reply_to, outcome);
    let recorded = Arc::clone(&recorded);
    Behaviors::receive_message(move |outcome| {
      recorded.lock().unwrap().push(outcome);
      Behaviors::same()
    })
  }));

  asked.receive_message().tell(7);

  assert_eq!(*outcomes.lock().unwrap(), ["reply 7"]);
}

// `self.unsafeUpcast ! AdaptMessage(...)` goes to a reference, which outlives
// the actor (`ActorContextImpl.scala:281-283`).
#[test]
fn the_outcome_for_an_asker_that_stopped_is_a_dead_letter() {
  let kit = ActorTestKit::new("AskOutlivesItsAsker");
  let asked = kit.create_test_probe::<ActorRef<u32>>();
  let outcomes = kit.create_test_probe::<String>();
  let asker = kit.spawn(asker(asked.actor_ref(), &outcomes));
  let reply_to = asked.receive_message();
  kit.stop(&asker);
  let dead_letters = kit.create_dead_letter_probe();

  reply_to.tell(7);

  let letter = dead_letters.receive_message();
  let message = letter.classic().message().payload_type_name();
  assert!(message.contains("AdaptMessage"), "{message}");
  assert_eq!(&letter.recipient().path(), asker.path());
  dead_letters.expect_no_message();
  outcomes.expect_no_message();
}

#[test]
fn the_outcome_reaches_an_asker_that_restarted_meanwhile() {
  let kit = ActorTestKit::new("AskOutlivesARestart");
  let asked = kit.create_test_probe::<ActorRef<u32>>();
  let handled = kit.create_test_probe::<String>();
  let (target, report) = (asked.actor_ref().clone(), handled.actor_ref().clone());
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
    report.tell("started".to_owned());
    let (target, report) = (target.clone(), report.clone());
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, message: String| {
      match message.as_str() {
        | "ask" => ctx.ask(&target, TIMEOUT, |reply_to| reply_to, outcome),
        | "fail" => panic_any(TestException::new("restart")),
        | _ => report.tell(message),
      }
      Behaviors::same()
    })
  });
  let asker = kit.spawn(Behaviors::supervise(behavior).on_failure::<TestException>(SupervisorStrategy::restart()));
  handled.expect_message("started".to_owned());
  asker.tell("ask".to_owned());
  let reply_to = asked.receive_message();
  asker.tell("fail".to_owned());
  handled.expect_message("started".to_owned());

  reply_to.tell(7);

  handled.expect_message("reply 7".to_owned());
}
