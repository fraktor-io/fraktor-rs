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

//! Ports `CallingThreadDispatcherModelSpec` (Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/testkit/CallingThreadDispatcherModelSpec.scala`),
//! which runs the cases of `ActorModelSpec` on a `CallingThreadDispatcher`.
//!
//! The cases are those of `actor_model_spec.rs`, on a dispatcher that has no
//! executor. "continue to process messages without failure when a thread gets
//! interrupted and doesn't throw an exception" is excluded, as it is there
//! (`docs/pekko-differences/1750-thread-interrupt-flag.yaml`).

use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::actor_model_spec::{
  assert_dispatcher, check_continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception,
  check_continue_to_process_messages_when_exception_is_thrown, check_dynamically_handle_its_own_life_cycle,
  check_handle_queueing_from_multiple_threads, check_handle_waves_of_actors,
  check_interrupt_nicely_replies_without_a_restart, check_not_double_deregister,
  check_not_process_messages_for_a_suspended_actor, check_process_messages_one_at_a_time, spec_system, DispatcherType,
  Interceptor, TEST_DISPATCHER,
};

// "A Calling Thread Dispatcher" must: dynamically handle its own life cycle
#[test]
fn dynamically_handle_its_own_life_cycle() {
  check_dynamically_handle_its_own_life_cycle(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: process messages one at a time
#[test]
fn process_messages_one_at_a_time() {
  check_process_messages_one_at_a_time(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: handle queueing from multiple threads
#[test]
fn handle_queueing_from_multiple_threads() {
  check_handle_queueing_from_multiple_threads(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: not process messages for a suspended actor
#[test]
fn not_process_messages_for_a_suspended_actor() {
  check_not_process_messages_for_a_suspended_actor(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: handle waves of actors
#[test]
fn handle_waves_of_actors() {
  check_handle_waves_of_actors(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: continue to process messages when a thread gets interrupted and throws an exception
#[test]
fn continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception() {
  check_continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception(
    DispatcherType::CallingThread,
  );
}

// Auxiliary to "continue to process messages without failure when a thread
// gets interrupted and doesn't throw an exception", without the interrupt flag.
#[test]
fn interrupt_nicely_replies_without_a_restart() {
  check_interrupt_nicely_replies_without_a_restart(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: continue to process messages when exception is thrown
#[test]
fn continue_to_process_messages_when_exception_is_thrown() {
  check_continue_to_process_messages_when_exception_is_thrown(DispatcherType::CallingThread);
}

// "A Calling Thread Dispatcher" must: not double-deregister
#[test]
fn not_double_deregister() {
  check_not_double_deregister(DispatcherType::CallingThread);
}

struct Starting {
  fails: bool,
}

impl Actor for Starting {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.fails {
      return Err(ActorError::message("the start fails on purpose"));
    }
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Waits until `holds`. The threads of the other dispatchers finish the end of a dropped
/// system, and let go of it after that.
fn comes_true(what: &str, holds: impl Fn() -> bool) {
  let time = TestTimeFactor::from_env();
  let deadline = Instant::now() + time.dilated(Duration::from_secs(10));
  while !holds() {
    assert!(Instant::now() < deadline, "{what}");
    thread::sleep(time.dilated(Duration::from_millis(1)));
  }
}

// Auxiliary: an actor whose start fails leaves its dispatcher as one that is
// stopped does, and nothing keeps the dispatcher once its system has gone.
#[test]
fn a_failed_start_and_the_end_of_the_system_leave_no_calling_thread_dispatcher() {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(DispatcherType::CallingThread, &interceptor);
  let starting = |fails| Props::new(move || Starting { fails }).with_dispatcher(TEST_DISPATCHER);

  system.actor_of(starting(true));
  assert_dispatcher(&mut system, &interceptor, 1);
  assert_eq!(interceptor.comings_and_goings(), (1, 1), "the actor that did not start has left");

  let context = system.dispatcher_execution_context(TEST_DISPATCHER).expect("the test dispatcher");
  system.actor_of(starting(false));
  let ended = system.when_terminated();
  drop(system);
  comes_true("the system ends", || ended.is_completed() && interceptor.stops() >= 2);
  assert_eq!(interceptor.comings_and_goings(), (2, 2), "the end of the system stops the other one");
  assert_eq!(interceptor.stops(), 2, "the closed scheduler runs the shutdown at once");

  context.execute(Box::new(|| {})).expect("the context still runs tasks");
  assert_eq!(interceptor.stops(), 3, "nothing can be scheduled, so the dispatcher shuts down with the task");
  drop(context);
  comes_true("the dispatcher is gone", || Arc::strong_count(&interceptor) == 1);
}

// ActorSystem.scala:1029 and CallingThreadDispatcher.scala:248
#[test]
fn the_default_execution_context_runs_on_the_caller_and_counts_the_task() {
  let interceptor = Arc::new(Interceptor::default());
  let config = DispatcherConfig { id: DEFAULT_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::new(vec![config]).with_interceptor(DEFAULT_DISPATCHER_ID, interceptor.clone());
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("DefaultCallingThread", Arc::new(ChannelBoundary::new()), setup);
  let context = system.execution_context();
  let (sender, receiver) = mpsc::channel();
  context
    .execute(Box::new(move || sender.send(thread::current().id()).expect("the receiver is live")))
    .expect("the task runs");
  assert_eq!(receiver.try_recv(), Ok(thread::current().id()));
  assert_dispatcher(&mut system, &interceptor, 1);

  let ended = system.when_terminated();
  drop(system);
  comes_true("the system ends", || ended.is_completed());
  let stops = interceptor.stops();
  context.execute(Box::new(|| {})).expect("the context outlives the system");
  assert_eq!(interceptor.stops(), stops + 1);
  drop(context);
  comes_true("the dispatcher is gone", || Arc::strong_count(&interceptor) == 1);
}
