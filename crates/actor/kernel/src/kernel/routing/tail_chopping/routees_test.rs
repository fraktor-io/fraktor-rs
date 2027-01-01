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

//! Unit tests for tail-chopping deliveries without a running actor system.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem;
use core::time::Duration;
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};
use std::sync::Mutex;

use super::TailChoppingRoutees;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::Status;
use crate::kernel::message::Message;
use crate::kernel::routing::{Routee, RouterDeliveryError};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{report_that_leaves, ChannelBoundary, FailingReports, REPORT_OF_REFUSAL};

const WITHIN: Duration = Duration::from_secs(5);

type Answers = Arc<Mutex<Vec<Message>>>;

fn asker(system: &mut ActorSystem) -> (ActorRef, Answers) {
  let answers = Answers::default();
  let recorded = answers.clone();
  let asker = system.function_ref("asker", move |_: Option<&ActorRef>, message: Message| {
    recorded.lock().unwrap().push(message);
  });
  (asker, answers)
}

fn failure(answers: &Answers) -> Option<RouterDeliveryError> {
  let answers = answers.lock().unwrap();
  assert_eq!(answers.len(), 1, "the asker is answered once");
  answers[0].downcast_ref::<Status>().and_then(Status::cause)?.downcast_ref::<RouterDeliveryError>().copied()
}

fn deliver(asker: &ActorRef, dead_letters: &ActorRef) {
  let routees = TailChoppingRoutees::new(&[Routee::NoRoutee], WITHIN, Duration::from_millis(100), None);
  routees.deliver(Message::new("question"), asker.clone(), dead_letters);
}

#[test]
fn a_delivery_without_an_actor_system_answers_with_a_typed_failure() {
  let mut system = ActorSystem::new("TailChoppingNoSystem", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut system);

  deliver(&asker, &asker.no_sender());

  assert_eq!(failure(&answers), Some(RouterDeliveryError::NoActorSystem));
}

#[test]
fn a_delivery_through_a_terminated_system_answers_with_a_typed_failure() {
  let mut asking = ActorSystem::new("TailChoppingAsker", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut asking);
  let mut ended = ActorSystem::new("TailChoppingEnded", Arc::new(ChannelBoundary::new()));
  drop(ended.terminate());
  ended.run_until_idle();

  deliver(&asker, &ended.dead_letters());

  assert_eq!(failure(&answers), Some(RouterDeliveryError::SystemNotRunning));
}

/// Keeps the tasks of a router until the test runs them.
#[derive(Default)]
struct HeldTasks(Mutex<Vec<Box<dyn FnOnce() + Send>>>);

impl TaskExecutor for HeldTasks {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push(task);
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {}
}

/// The first round has no delay, so the scheduler gives it to the router's
/// dispatcher (`LightArrayRevolverScheduler.scala:223-227`), and not to the
/// caller of `send`, also in a system that is driven by hand (#2635).
#[test]
fn the_first_question_is_a_task_of_the_routers_dispatcher_in_a_system_driven_by_hand() {
  let mut system = ActorSystem::new("TailChoppingByHand", Arc::new(ChannelBoundary::new()));
  let (asker, _answers) = asker(&mut system);
  let asked = Arc::new(Mutex::new(0));
  let count = Arc::clone(&asked);
  let routee = system.function_ref("routee", move |_: Option<&ActorRef>, _: Message| *count.lock().unwrap() += 1);
  let held = Arc::new(HeldTasks::default());
  let context: Arc<dyn TaskExecutor> = Arc::clone(&held) as Arc<dyn TaskExecutor>;
  let routees =
    TailChoppingRoutees::new(&[Routee::ActorRef(routee)], WITHIN, Duration::from_millis(100), Some(context));

  routees.deliver(Message::new("question"), asker, &system.dead_letters());
  assert_eq!(*asked.lock().unwrap(), 0, "`send` asks nobody itself");

  for task in mem::take(&mut *held.0.lock().unwrap()) {
    task();
  }
  assert_eq!(*asked.lock().unwrap(), 1, "the router's dispatcher asks the first routee");
}

/// Refuses every task, and counts what it has to report.
#[derive(Default)]
struct RefusingContext(Mutex<usize>);

impl TaskExecutor for RefusingContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    Err(RejectedExecution::new(Runnable::from_boxed(task)).into())
  }

  fn report_failure(&self, _message: Option<&str>) {
    *self.0.lock().unwrap() += 1;
  }
}

/// A send returns nothing, so the dispatcher hears of its refusal, and the request ends.
#[test]
fn a_first_question_that_the_routers_dispatcher_refuses_is_reported_and_ends_the_request() {
  let mut system = ActorSystem::new("TailChoppingRefused", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut system);
  let refusing = Arc::new(RefusingContext::default());
  let context: Arc<dyn TaskExecutor> = Arc::clone(&refusing) as Arc<dyn TaskExecutor>;
  let routees = TailChoppingRoutees::new(&[Routee::NoRoutee], WITHIN, Duration::from_millis(100), Some(context));

  routees.deliver(Message::new("question"), asker, &system.dead_letters());

  assert_eq!(*refusing.0.lock().unwrap(), 1);
  assert!(answers.lock().unwrap().is_empty());
  assert_eq!(Arc::strong_count(&refusing), 2, "only the routees and the test hold the dispatcher");
}

/// The refusal leaves `scheduler.schedule` without a delay, and with it the send
/// (`LightArrayRevolverScheduler.scala:221-227`, `TailChopping.scala:84-114`).
#[test]
fn a_report_that_panics_for_a_refused_first_question_reaches_the_one_that_sends() {
  let mut system = ActorSystem::new("TailChoppingReport", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut system);
  let refusing = Arc::new(FailingReports::refusing());
  let context: Arc<dyn TaskExecutor> = Arc::clone(&refusing) as Arc<dyn TaskExecutor>;
  let routees = TailChoppingRoutees::new(&[Routee::NoRoutee], WITHIN, Duration::from_millis(100), Some(context));

  let send = || routees.deliver(Message::new("question"), asker, &system.dead_letters());
  assert_eq!(report_that_leaves(send), REPORT_OF_REFUSAL);
  assert!(answers.lock().unwrap().is_empty());
  assert_eq!(Arc::strong_count(&refusing), 2, "the request has ended");
}
