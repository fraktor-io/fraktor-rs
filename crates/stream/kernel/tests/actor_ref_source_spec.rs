// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/ActorRefSourceSpec.scala` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod log_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use log_probe::{CapturedLog, LogProbe};
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{any::Any, fmt, panic::catch_unwind, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dead_letter::DeadLetter, logging::LogLevel, Kill, PoisonPill, Status},
  event::EventClass,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::{BufferOverflowError, StreamError},
  operators::OverflowStrategy,
  stage_actor::StreamSupervisor,
};
use support::{ActorProbe, ActorStreamProbe, CapturedLog, LogProbe, TestSystem, TestTime};

fn ok_drains() -> CompletionMatcher {
  CompletionMatcher::new(|message: &Message| (message == "ok").then_some(CompletionStrategy::Draining))
}

fn ok_immediately() -> CompletionMatcher {
  CompletionMatcher::new(|message: &Message| (message == "ok").then_some(CompletionStrategy::Immediately))
}

fn materialize<T: Clone + Send + Sync + fmt::Debug + PartialEq + 'static>(
  supervisor: &StreamSupervisor,
  source: ActorRefSource<T>,
) -> (ActorRef, ActorStreamProbe<(), T>) {
  let mut reference = None;
  let probe = ActorStreamProbe::source(supervisor, |out| {
    let (logic, actor) = source.try_create_logic(out, &Attributes::none(), supervisor).expect("register source");
    reference = Some(actor);
    logic
  });
  (reference.expect("materialized ActorRef"), probe)
}

fn int_source(completion: CompletionMatcher, buffer: u32, overflow: OverflowStrategy) -> ActorRefSource<i32> {
  ActorRefSource::new(completion, FailureMatcher::empty(), buffer, overflow)
}

#[test]
fn emit_received_messages_to_the_stream() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-emit");
  let (actor, mut s) = materialize(&supervisor, int_source(CompletionMatcher::empty(), 10, OverflowStrategy::Fail));
  s.request(2);
  actor.tell(1_i32, actor.no_sender());
  s.expect_next(1);
  actor.tell(2_i32, actor.no_sender());
  s.expect_next(2);
  actor.tell(3_i32, actor.no_sender());
  s.expect_no_message(TestTime::dilated(Duration::from_millis(500)));
}

#[test]
fn buffer_when_needed() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-buffer");
  let (actor, mut s) =
    materialize(&supervisor, int_source(CompletionMatcher::empty(), 100, OverflowStrategy::DropHead));
  for n in 1..=20 {
    actor.tell(n, actor.no_sender());
  }
  s.request(10);
  for n in 1..=10 {
    s.expect_next(n);
  }
  s.request(10);
  for n in 11..=20 {
    s.expect_next(n);
  }
  for n in 200..=399 {
    actor.tell(n, actor.no_sender());
  }
  s.request(100);
  for n in 300..=399 {
    s.expect_next(n);
  }
}

#[test]
fn terminate_when_the_stream_is_cancelled() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-cancel");
  let mut test_actor = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, int_source(CompletionMatcher::empty(), 0, OverflowStrategy::Fail));
  test_actor.watch(&actor);
  s.cancel();
  test_actor.expect_terminated(&actor);
}

#[test]
fn not_fail_when_0_buffer_space_and_demand_is_signalled() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-zero-buffer");
  let mut test_actor = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, int_source(CompletionMatcher::empty(), 0, OverflowStrategy::DropHead));
  test_actor.watch(&actor);
  s.request(100);
  s.cancel();
  test_actor.expect_terminated(&actor);
}

// Auxiliary to the case above (review of #2589): a source with no buffer has no `DropHead` to
// apply, so an element that arrives while downstream waits is pushed straight away
// (`ActorRefSource.scala:60-63` keeps no buffer for 0, `:164-177` pushes when the port is available).
#[test]
fn deliver_an_element_on_demand_with_0_buffer_space_and_drop_head() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-zero-buffer-delivers");
  let mut test_actor = ActorProbe::new(&mut system);
  let (actor, mut s) = materialize(&supervisor, int_source(CompletionMatcher::empty(), 0, OverflowStrategy::DropHead));
  test_actor.watch(&actor);
  s.request(100);
  actor.tell(7_i32, actor.no_sender());
  s.expect_next(7);
  s.cancel();
  test_actor.expect_terminated(&actor);
}

fn drain_after_three(completion_label: &str, matcher: CompletionMatcher, signal: impl Any + Send + Sync) {
  let (_system, supervisor) = TestSystem::start(completion_label);
  let (actor, mut s) = materialize(&supervisor, int_source(matcher, 3, OverflowStrategy::Fail));
  for n in 1..=3 {
    actor.tell(n, actor.no_sender());
  }
  actor.tell(signal, actor.no_sender());
  s.request(10);
  s.expect_next(1).expect_next(2).expect_next(3).expect_complete();
}

#[test]
fn signal_buffered_elements_and_complete_the_stream_after_receiving_status_success() {
  let matcher = CompletionMatcher::new(|message: &Message| {
    message
      .downcast_ref::<Status>()
      .and_then(Status::value)
      .is_some_and(|value| value == "ok")
      .then_some(CompletionStrategy::Draining)
  });
  drain_after_three("ActorRefSourceSpec-status-success", matcher, Status::success("ok"));
}

#[test]
fn signal_buffered_elements_and_complete_the_stream_after_receiving_a_status_success_companion() {
  let matcher = CompletionMatcher::new(|message: &Message| {
    message
      .downcast_ref::<Status>()
      .and_then(Status::value)
      .is_some_and(|value| value.downcast_ref::<()>().is_some())
      .then_some(CompletionStrategy::Draining)
  });
  drain_after_three("ActorRefSourceSpec-status-success-companion", matcher, Status::success(()));
}

#[test]
fn signal_buffered_elements_and_complete_the_stream_after_receiving_a_status_success_with_completion_strategy_draining()
{
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-draining");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 100, OverflowStrategy::Fail));
  for n in 1..=20 {
    actor.tell(n, actor.no_sender());
  }
  actor.tell("ok", actor.no_sender());
  s.request(10);
  for n in 1..=10 {
    s.expect_next(n);
  }
  s.expect_no_message(TestTime::dilated(Duration::from_millis(20)));
  s.request(10);
  for n in 11..=20 {
    s.expect_next(n);
  }
  s.expect_complete();
}

#[test]
fn not_signal_buffered_elements_but_complete_immediately_the_stream_after_receiving_a_status_success_with_completion_strategy_immediately(
) {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-immediately");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_immediately(), 100, OverflowStrategy::Fail));
  for n in 1..=20 {
    actor.tell(n, actor.no_sender());
  }
  actor.tell("ok", actor.no_sender());
  s.request(10);
  s.expect_complete();
}

#[test]
fn not_buffer_elements_after_receiving_status_success() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-no-buffer-after-success");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 3, OverflowStrategy::DropBuffer));
  for n in 1..=3 {
    actor.tell(n, actor.no_sender());
  }
  actor.tell("ok", actor.no_sender());
  for _ in 0..3 {
    actor.tell(100_i32, actor.no_sender());
  }
  s.request(10);
  s.expect_next(1).expect_next(2).expect_next(3).expect_complete();
}

#[test]
fn complete_and_materialize_the_stream_after_receiving_completion_message() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-complete");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 3, OverflowStrategy::DropBuffer));
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
}

#[test]
fn fail_the_stream_when_receiving_failure_message() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-failure");
  let failure = FailureMatcher::new(|message: &Message| {
    message
      .downcast_ref::<Status>()
      .filter(|status| status.is_failure())
      .map(|_| StreamError::from_message("testfailure"))
  });
  let (actor, mut s) = materialize(
    &supervisor,
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), failure, 10, OverflowStrategy::Fail),
  );
  actor.tell(Status::failure(StreamError::from_message("testfailure")), actor.no_sender());
  assert_eq!(s.expect_error().to_string(), "testfailure");
}

#[test]
fn set_actor_name_equal_to_stage_name() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-name");
  let name = "SomeCustomName";
  let source = int_source(ok_drains(), 10, OverflowStrategy::Fail).with_attributes(Attributes::name(name));
  let (actor, _s) = materialize(&supervisor, source);
  assert!(actor.path().name().contains(name), "{}", actor.path());
  actor.tell("ok", actor.no_sender());
}

#[test]
fn be_possible_to_run_immediately_reproducer_of_26714() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-26714");
  for _ in 0..100 {
    let (_actor, mut s) = materialize(
      &supervisor,
      ActorRefSource::<String>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 10000, OverflowStrategy::Fail),
    );
    s.shutdown();
  }
}

#[test]
fn materialize_even_when_the_stream_supervisor_is_not_yet_started() {
  for i in 1..=5 {
    let (system, supervisor) = TestSystem::start(&format!("ActorRefSource-startup-race-{i}"));
    let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 8, OverflowStrategy::Fail));
    actor.tell("ok", actor.no_sender());
    s.expect_complete();
    drop(system);
  }
}

#[test]
fn push_directly_without_buffer_round_trip_when_buffer_is_empty_and_demand_exists() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-direct-push");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 100, OverflowStrategy::Fail));
  s.request(10);
  for n in 1..=10 {
    actor.tell(n, actor.no_sender());
    s.expect_next(n);
  }
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
}

fn ignore_control(control: Message, label: &str) {
  let (_system, supervisor) = TestSystem::start(label);
  let (actor, mut s) = materialize(
    &supervisor,
    ActorRefSource::<&'static str>::new(ok_drains(), FailureMatcher::empty(), 10, OverflowStrategy::Fail),
  );
  s.request(10);
  actor.tell(control, actor.no_sender());
  s.expect_no_message(TestTime::dilated(Duration::from_millis(300)));
  actor.tell("real-element", actor.no_sender());
  s.expect_next("real-element");
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
}

#[test]
fn ignore_poison_pill_and_not_emit_it_as_a_data_element() {
  ignore_control(Message::new(PoisonPill), "ActorRefSourceSpec-poison");
}

#[test]
fn ignore_kill_and_not_emit_it_as_a_data_element() {
  ignore_control(Message::new(Kill), "ActorRefSourceSpec-kill");
}

#[test]
fn not_fail_when_messages_are_sent_after_stream_completion() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-after-completion");
  let mut dead = ActorProbe::new(&mut system);
  let sender = ActorProbe::new(&mut system);
  system.event_stream().subscribe(Some(dead.reference()), EventClass::of::<DeadLetter>());
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 10, OverflowStrategy::Fail));
  actor.tell("ok", actor.no_sender());
  s.expect_complete();
  actor.tell(42_i32, sender.reference());
  actor.tell(43_i32, sender.reference());
  // The original's comment: "After completion, FunctionRef should be removed; messages go to
  // dead letters" (`ActorRefSourceSpec.scala:312`).
  for expected in [42_i32, 43] {
    let letter = dead.expect_msg_type::<DeadLetter>();
    assert_eq!(letter.message().downcast_ref::<i32>(), Some(&expected));
    assert_eq!(letter.sender(), &sender.reference());
  }
  assert!(s.interpreter().async_inputs().is_empty(), "no message after completion reaches the stage");
}

#[test]
fn fail_when_the_buffer_overflows_with_the_fail_strategy() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-overflow");
  let (actor, mut s) = materialize(&supervisor, int_source(CompletionMatcher::empty(), 1, OverflowStrategy::Fail));
  actor.tell(1_i32, actor.no_sender());
  actor.tell(2_i32, actor.no_sender());
  let error = s.expect_error();
  assert_eq!(error.downcast_ref::<BufferOverflowError>(), Some(&BufferOverflowError::new(1)));
}

#[test]
fn rejects_backpressure_before_materialization() {
  for size in [0, 1] {
    let result = catch_unwind(|| int_source(CompletionMatcher::empty(), size, OverflowStrategy::Backpressure));
    assert!(result.is_err(), "actorRef accepted Backpressure with buffer size {size}");
  }
}

#[test]
fn a_matching_failure_skips_the_completion_matcher() {
  let (_system, supervisor) = TestSystem::start("ActorRefSourceSpec-failure-before-completion");
  let source = ActorRefSource::<i32>::new(
    CompletionMatcher::new(|_| panic!("completion matcher ran after a failure match")),
    FailureMatcher::new(|_| Some(StreamError::from_message("matched failure"))),
    1,
    OverflowStrategy::Fail,
  );
  let (actor, mut probe) = materialize(&supervisor, source);
  actor.tell("failure", actor.no_sender());
  assert_eq!(probe.expect_error().to_string(), "matched failure");
}

/// The logs of the source about an element that it drops.
fn dropping(logs: Vec<CapturedLog>) -> Vec<(LogLevel, String)> {
  let of_the_source = logs.into_iter().filter(|log| log.message.starts_with("Dropping element"));
  of_the_source.map(|log| (log.level, log.message)).collect()
}

/// `ActorRefSource.scala:114-119`
#[test]
fn name_the_late_element_and_the_pending_ones_while_draining() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-late-log");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 3, OverflowStrategy::Fail));
  let logs = LogProbe::attach(&mut system);
  for element in [1_i32, 2] {
    actor.tell(element, actor.no_sender());
  }
  actor.tell("ok", actor.no_sender());
  actor.tell(3_i32, actor.no_sender());
  s.expect_no_message(Duration::ZERO);
  let text = "Dropping element because Status.Success received already, only draining already buffered elements: [3] \
              (pending: [2] in stream [actorRefSource])";
  assert_eq!(dropping(logs.wait_for(1)), [(LogLevel::Warning, text.to_owned())]);
}

/// `ActorRefSource.scala:173-176`
#[test]
fn name_the_element_that_finds_neither_demand_nor_a_buffer() {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceSpec-no-demand-log");
  let (actor, mut s) = materialize(&supervisor, int_source(ok_drains(), 0, OverflowStrategy::Fail));
  let logs = LogProbe::attach(&mut system);
  actor.tell(7_i32, actor.no_sender());
  s.expect_no_message(Duration::ZERO);
  let text = "Dropping element because there is no downstream demand and no buffer: [7] in stream [actorRefSource]";
  assert_eq!(dropping(logs.wait_for(1)), [(LogLevel::Debug, text.to_owned())]);
}
