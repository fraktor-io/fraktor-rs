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

//! Port of `stream-tests/.../impl/TimeoutsSpec.scala` (`TimeoutsSpec` and `TimeoutChecksSpec`, #1893).
//!
//! The original waits on the wall clock; here the probe's clock is advanced by hand
//! (`expectNoMessage(d)` advances it by `d`, an expectation advances it through due timers for
//! at most 3 seconds, `Thread.sleep(d)` is an advance of `d`).
//! The `IdleTimeoutBidi` cases are in `idle_timeout_bidi_spec.rs`; the subscription timeout
//! cases wait for `Source.asSubscriber`, which the kernel does not have yet.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::{
  async_time::{
    timers::{
      BackpressureTimeoutStage, CompletionTimeoutStage, IdleTimeoutStage, InitialTimeoutStage, StreamTimeoutError,
      StreamTimeoutKind,
    },
    StageTimerRegistry,
  },
  kernel::{error::StreamError, stage::StageLogic},
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn secs(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

fn initial_timeout(timeout: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, r: &StageTimerRegistry| InitialTimeoutStage::new(timeout).build_stage_logic(id, i, o, r))
  }
}

fn completion_timeout(timeout: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain
      .via(move |id, i, o, r: &StageTimerRegistry| CompletionTimeoutStage::new(timeout).build_stage_logic(id, i, o, r))
  }
}

fn idle_timeout(timeout: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, r: &StageTimerRegistry| IdleTimeoutStage::new(timeout).build_stage_logic(id, i, o, r))
  }
}

fn backpressure_timeout(timeout: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, r: &StageTimerRegistry| -> StageLogic {
      BackpressureTimeoutStage::new(timeout).build_stage_logic(id, i, o, r)
    })
  }
}

fn hundred() -> Vec<Result<i32, StreamError>> {
  (1..=100).map(Ok).collect()
}

fn hundred_then_failure() -> Vec<Result<i32, StreamError>> {
  let mut elements = hundred();
  elements.push(Err(StreamError::from_message("test")));
  elements
}

/// `grouped(200).runWith(Sink.head)` awaited for 3 seconds: all elements or the failure.
fn run_grouped<S: Send + 'static>(probe: &mut AsyncTimeProbe<S, i32>) -> Result<Vec<i32>, StreamError> {
  probe.request(u64::MAX / 2);
  let mut elements = Vec::new();
  loop {
    match probe.next_signal_within(secs(3)) {
      | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
      | Some(AsyncTimeSignal::Complete) => return Ok(elements),
      | Some(AsyncTimeSignal::Error(error)) => return Err(error),
      | None => panic!("not completed within 3 seconds, got {elements:?}"),
    }
  }
}

fn timeout_kind(error: &StreamError) -> Option<StreamTimeoutKind> {
  error.downcast_ref::<StreamTimeoutError>().map(StreamTimeoutError::kind)
}

// InitialTimeout

#[test]
fn initial_timeout_must_pass_through_elements_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred(), initial_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect("elements"), (1..=100).collect::<Vec<_>>());
}

#[test]
fn initial_timeout_must_pass_through_error_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred_then_failure(), initial_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect_err("TE").to_string(), "test");
}

#[test]
fn initial_timeout_must_fail_if_no_initial_element_passes_until_timeout() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(initial_timeout(secs(1)));
  probe.expect_no_message(ms(500));
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "The first element has not yet passed through in 1 second.");
  assert_eq!(timeout_kind(&error), Some(StreamTimeoutKind::Initial));
}

// CompletionTimeout

#[test]
fn completion_timeout_must_pass_through_elements_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred(), completion_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect("elements"), (1..=100).collect::<Vec<_>>());
}

#[test]
fn completion_timeout_must_pass_through_error_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred_then_failure(), completion_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect_err("TE").to_string(), "test");
}

#[test]
fn completion_timeout_must_fail_if_not_completed_until_timeout() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(completion_timeout(secs(2)));
  probe.send_next(1).request_next(1).expect_no_message(ms(500));
  probe.send_next(2).request_next(2).expect_no_message(ms(500));
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "The stream has not been completed in 2 seconds.");
  assert_eq!(timeout_kind(&error), Some(StreamTimeoutKind::Completion));
}

// IdleTimeout

#[test]
fn idle_timeout_must_pass_through_elements_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred(), idle_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect("elements"), (1..=100).collect::<Vec<_>>());
}

#[test]
fn idle_timeout_must_pass_through_error_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred_then_failure(), idle_timeout(secs(2)));
  assert_eq!(run_grouped(&mut probe).expect_err("TE").to_string(), "test");
}

#[test]
fn idle_timeout_must_fail_if_time_between_elements_is_too_large() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(idle_timeout(secs(1)));
  for _ in 1..=4 {
    probe.send_next(1).request_next(1).expect_no_message(ms(500));
  }
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "No elements passed in the last 1 second.");
  assert_eq!(timeout_kind(&error), Some(StreamTimeoutKind::Idle));
}

#[test]
fn idle_timeout_must_not_fail_before_timeout_elapses_from_stream_start() {
  // The stages start 500 ms after they were created: the deadline counts from `preStart`.
  let timeout = secs(1);
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_start_delay(16, ms(500), idle_timeout(timeout));
  probe.request(1).expect_no_message(timeout - ms(200));
  probe.send_next(42).expect_next(42);
  probe.send_complete().expect_complete();
}

#[test]
fn idle_timeout_must_not_fail_prematurely_when_materialization_is_delayed_under_load() {
  // 30 streams of `Source.maybe.idleTimeout(300 ms).recover(-1).takeWithin(1200 ms)` into
  // `Sink.headOption`: each yields -1 (idle timeout) or nothing, and never fails at once.
  let timeout = ms(300);
  for _ in 0..30 {
    let start_delay = timeout * 2;
    let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_start_delay(16, start_delay, idle_timeout(timeout));
    probe.request(1);
    assert!(probe.next_signal_within(Duration::ZERO).is_none(), "must not fail upon materialization");
    let head = match probe.next_signal_within(timeout * 4) {
      | Some(AsyncTimeSignal::Error(error)) if timeout_kind(&error) == Some(StreamTimeoutKind::Idle) => Some(-1),
      | Some(AsyncTimeSignal::Next(element)) => Some(element),
      | None => None,
      | other => panic!("unexpected {other:?}"),
    };
    assert!(matches!(head, Some(-1) | None), "{head:?}");
    assert!(probe.elapsed() >= start_delay + timeout, "the timeout fired after {:?}", probe.elapsed());
  }
}

// BackpressureTimeout

#[test]
fn backpressure_timeout_must_pass_through_elements_unmodified() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements(hundred(), backpressure_timeout(secs(1)));
  assert_eq!(run_grouped(&mut probe).expect("elements"), (1..=100).collect::<Vec<_>>());
}

#[test]
fn backpressure_timeout_must_succeed_if_subscriber_demand_arrives() {
  let mut probe = AsyncTimeProbe::<i32, i32>::from_elements((1..=4).map(Ok).collect(), backpressure_timeout(secs(1)));
  for i in 1..=3 {
    probe.request_next(i).expect_no_message(ms(250));
  }
  probe.request_next(4).expect_complete();
}

#[test]
fn backpressure_timeout_must_not_throw_if_publisher_is_less_frequent_than_timeout() {
  let mut probe = AsyncTimeProbe::<String, String>::manual(backpressure_timeout(secs(1)));
  probe.request(2).expect_no_message(secs(1));
  probe.send_next(String::from("Quick Msg")).expect_next(String::from("Quick Msg"));
  probe.expect_no_message(secs(3));
  probe.send_next(String::from("Slow Msg")).expect_next(String::from("Slow Msg"));
  probe.send_complete().expect_complete();
}

#[test]
fn backpressure_timeout_must_not_throw_if_publisher_wont_perform_emission_ever() {
  let mut probe = AsyncTimeProbe::<String, String>::manual(backpressure_timeout(secs(1)));
  probe.request(16).expect_no_message(secs(2));
  probe.send_complete().expect_complete();
}

#[test]
fn backpressure_timeout_must_throw_if_subscriber_wont_generate_demand_on_time() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(backpressure_timeout(secs(1)));
  probe.request(1);
  probe.send_next(1).expect_next(1);
  probe.advance(secs(3));
  assert_eq!(probe.expect_error().to_string(), "No demand signalled in the last 1 second.");
}

#[test]
fn backpressure_timeout_must_throw_if_subscriber_never_generate_demand() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(backpressure_timeout(secs(1)));
  probe.advance(secs(3));
  let error = probe.expect_error();
  assert_eq!(error.to_string(), "No demand signalled in the last 1 second.");
  assert_eq!(timeout_kind(&error), Some(StreamTimeoutKind::Backpressure));
}

#[test]
fn backpressure_timeout_must_not_throw_if_publisher_completes_without_fulfilling_subscribers_demand() {
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(backpressure_timeout(secs(1)));
  probe.request(2);
  probe.send_next(1).expect_next(1);
  probe.expect_no_message(secs(2));
  probe.send_complete().expect_complete();
}

#[test]
fn backpressure_timeout_must_not_fail_before_timeout_elapses_from_stream_start() {
  // The stages start 500 ms after they were created: the deadline counts from `preStart`.
  let timeout = secs(1);
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_with_start_delay(16, ms(500), backpressure_timeout(timeout));
  probe.expect_no_message(timeout - ms(200));
  probe.send_complete().expect_complete();
}

// TimeoutChecksSpec: Timeout check interval

#[test]
fn timeout_check_interval_must_run_twice_for_timeouts_under_800ms() {
  assert_eq!(IdleTimeoutStage::check_interval(ms(800)), ms(100));
}

#[test]
fn timeout_check_interval_must_run_every_8th_of_the_value_for_timeouts_under_1s() {
  assert_eq!(IdleTimeoutStage::check_interval(ms(999)), Duration::from_nanos(999_000_000 / 8));
}

#[test]
fn timeout_check_interval_must_run_every_1s_for_timeouts_over_1s() {
  assert_eq!(IdleTimeoutStage::check_interval(ms(1001)), secs(1));
}
