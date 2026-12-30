// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowWithContextThrottleSpec.scala` (Pekko v2.0.0).
//!
//! The original waits on the wall clock. Here the clock of the probe moves by hand, so `expectNoMessage(d)` and
//! `expectNext` keep their meaning without a wait, as in `flow_throttle_spec`.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  async_time::{throttle::ThrottleMode::Shaping, FlowWithContext, SourceWithContext},
  dsl::Flow,
};
use fraktor_stream_testkit::testkit::async_time::AsyncTimeProbe;

const AUTOMATIC: i32 = -1;
const HUNDRED_DAYS: Duration = Duration::from_secs(100 * 24 * 60 * 60);

/// `Message` (`SourceWithContextSpec.scala:28`).
#[derive(Clone, Debug, PartialEq)]
struct Message {
  data: String,
  offset: i64,
}

type Messages = SourceWithContext<Message, Message, i64>;
type Throttle = FlowWithContext<(Message, i64), Message, i64>;

const fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn message(data: impl Into<String>, offset: i64) -> Message {
  Message { data: data.into(), offset }
}

/// `(1 to 5).map(toMessage)`.
fn five_messages() -> Vec<Message> {
  (1..=5).map(|i| message(format!("data-{i}"), i)).collect()
}

fn with_its_offset(message: Message) -> (Message, i64) {
  let offset = message.offset;
  (message, offset)
}

/// `asSourceWithContext(m => m.offset)`.
fn with_offsets() -> Messages {
  SourceWithContext::as_source_with_context(|m: &Message| m.offset)
}

/// `_.data.length`.
fn length(message: &Message) -> i32 {
  i32::try_from(message.data.len()).expect("a short message")
}

/// Runs `five_messages` through `source`.
fn run_five(source: Messages) -> AsyncTimeProbe<Message, (Message, i64)> {
  AsyncTimeProbe::from_elements_via(five_messages().into_iter().map(Ok).collect(), &source.as_flow())
}

fn expect_all_five(source: Messages) {
  run_five(source).request(5).expect_next_n(five_messages().into_iter().map(with_its_offset)).expect_complete();
}

fn expect_only_the_first(source: Messages) {
  let mut probe = run_five(source);
  probe.request(5).expect_next((message("data-1", 1), 1)).expect_no_message(ms(100)).cancel();
  assert_eq!(probe.registry().queued(), 0, "the cancellation releases the timer of the 100 days");
}

fn expect_one_per_tick(source: Messages) {
  let mut probe = AsyncTimeProbe::<Message, (Message, i64)>::manual_via(2, &source.as_flow());
  probe.request(20);
  probe.send_next(message("a", 1)).expect_no_message(ms(150)).expect_next((message("a", 1), 1));
  probe.send_next(message("b", 2)).expect_no_message(ms(150)).expect_next((message("b", 2), 2));
  probe.send_complete().expect_complete();
}

fn expect_pauses_by_cost(source: Messages) {
  // `genMessage(i * 2, i)`.
  let list: Vec<_> = (1..=4_u8).map(|i| message("a".repeat(usize::from(i) * 2), i64::from(i))).collect();
  let elements = source.as_flow().via(Flow::from_function(|(message, _): (Message, i64)| message));
  let mut probe = AsyncTimeProbe::from_elements_via(list.iter().cloned().map(Ok).collect(), &elements);
  probe.request(4).expect_next(list[0].clone());
  probe.expect_no_message(ms(300)).expect_next(list[1].clone());
  probe.expect_no_message(ms(500)).expect_next(list[2].clone());
  probe.expect_no_message(ms(700)).expect_next(list[3].clone());
  probe.expect_complete();
}

/// throttle() on FlowWithContextOps must: on FlowWithContext must: work for the happy case
/// (`FlowWithContextThrottleSpec.scala:34-47`).
#[test]
fn on_flow_with_context_work_for_the_happy_case() {
  let throttle = Throttle::identity().throttle_with_burst(19, ms(1000), AUTOMATIC, Shaping).expect("a valid rate");
  expect_all_five(with_offsets().via(throttle));
}

/// throttle() on FlowWithContextOps must: on FlowWithContext must: accept very high rates
/// (`FlowWithContextThrottleSpec.scala:49-62`).
#[test]
fn on_flow_with_context_accept_very_high_rates() {
  let throttle =
    Throttle::identity().throttle_with_burst(1, Duration::from_nanos(1), 0, Shaping).expect("a valid rate");
  expect_all_five(with_offsets().via(throttle));
}

/// throttle() on FlowWithContextOps must: on FlowWithContext must: accept very low rates
/// (`FlowWithContextThrottleSpec.scala:64-78`).
#[test]
fn on_flow_with_context_accept_very_low_rates() {
  let throttle = Throttle::identity().throttle_with_burst(1, HUNDRED_DAYS, 1, Shaping).expect("a valid rate");
  expect_only_the_first(with_offsets().via(throttle));
}

/// throttle() on FlowWithContextOps must: on FlowWithContext must: emit single element per tick
/// (`FlowWithContextThrottleSpec.scala:80-103`).
#[test]
fn on_flow_with_context_emit_single_element_per_tick() {
  let throttle = Throttle::identity().throttle_with_burst(1, ms(300), 0, Shaping).expect("a valid rate");
  expect_one_per_tick(with_offsets().via(throttle));
}

/// throttle() on FlowWithContextOps must: on FlowWithContext must: emit elements according to cost
/// (`FlowWithContextThrottleSpec.scala:105-124`).
#[test]
fn on_flow_with_context_emit_elements_according_to_cost() {
  let throttle =
    Throttle::identity().throttle_weighted_with_burst(2, ms(200), 0, length, Shaping).expect("a valid rate");
  expect_pauses_by_cost(with_offsets().via(throttle));
}

/// throttle() on FlowWithContextOps must: on SourceWithContext must: work for the happy case
/// (`FlowWithContextThrottleSpec.scala:128-140`).
#[test]
fn on_source_with_context_work_for_the_happy_case() {
  expect_all_five(with_offsets().throttle_with_burst(19, ms(1000), AUTOMATIC, Shaping).expect("a valid rate"));
}

/// throttle() on FlowWithContextOps must: on SourceWithContext must: accept very high rates
/// (`FlowWithContextThrottleSpec.scala:142-154`).
#[test]
fn on_source_with_context_accept_very_high_rates() {
  expect_all_five(with_offsets().throttle_with_burst(1, Duration::from_nanos(1), 0, Shaping).expect("a valid rate"));
}

/// throttle() on FlowWithContextOps must: on SourceWithContext must: accept very low rates
/// (`FlowWithContextThrottleSpec.scala:156-169`).
#[test]
fn on_source_with_context_accept_very_low_rates() {
  expect_only_the_first(with_offsets().throttle_with_burst(1, HUNDRED_DAYS, 1, Shaping).expect("a valid rate"));
}

/// throttle() on FlowWithContextOps must: on SourceWithContext must: emit single element per tick
/// (`FlowWithContextThrottleSpec.scala:171-193`).
#[test]
fn on_source_with_context_emit_single_element_per_tick() {
  expect_one_per_tick(with_offsets().throttle_with_burst(1, ms(300), 0, Shaping).expect("a valid rate"));
}

/// throttle() on FlowWithContextOps must: on SourceWithContext must: emit elements according to cost
/// (`FlowWithContextThrottleSpec.scala:195-213`).
#[test]
fn on_source_with_context_emit_elements_according_to_cost() {
  expect_pauses_by_cost(
    with_offsets().throttle_weighted_with_burst(2, ms(200), 0, length, Shaping).expect("a valid rate"),
  );
}
