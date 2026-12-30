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

//! Port of `stream-tests/.../scaladsl/FlowPrefixAndTailSpec.scala` (Pekko v2.0.0).
//!
//! `Flow` has no `prefixAndTail` yet, so [`prefix_and_tail`] wires the stage that it adds
//! (`Flow.scala:2638-2639`).
//!
//! Two cases are not here. See `ledger/nodes.yaml`:
//! - `handle negative take count` (`:79-88`): the stage takes a `usize`.
//! - `pass along early cancellation` (`:261-272`): it needs `Source.asSubscriber` (`Source.scala:712`).

extern crate fraktor_actor;

use std::{sync::Arc, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  boundary::{Publisher, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFlow,
  operators::{basic_sources_sinks::SinkValue, FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  substream::{prefix_and_tail::PrefixAndTailStage, source::SubSource},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{
  flow_switch_spec::expect_cancellation,
  fusing_spec::{grouped, source_of},
  stage_blueprint::{await_result, head},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// `(Seq[Int], Source[Int, ?])`.
type PrefixAndTail = (Vec<i32>, SubSource<i32>);

/// Gives the ports of [`PrefixAndTailStage`] their element types, and the timers of its island.
struct Prefixed(PrefixAndTailStage<i32>);

impl TypedFlowStage for Prefixed {
  type In = i32;
  type Out = PrefixAndTail;
}

impl FlowStage for Prefixed {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (stage_id, timers) = (cx.stage_id().expect("a stage id"), cx.env().timers().expect("stage timers"));
    Ok((self.0.build_stage_logic(stage_id, in_conn, out_conn, timers, cx.inherited())?, NotUsed))
  }
}

/// `prefixAndTail(n)`.
fn prefix_and_tail(n: usize) -> Flow<i32, PrefixAndTail, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(Prefixed(PrefixAndTailStage::new(n))))
}

/// The settings of the spec (`FlowPrefixAndTailSpec.scala:26-29`).
fn small_buffers() -> Attributes {
  Attributes::input_buffer(2, 2).expect("a valid input buffer")
}

fn range(from: i32, to: i32) -> Source<i32> {
  Source::from_vec((from..=to).collect())
}

/// `source.prefixAndTail(n).runWith(newHeadSink)`.
fn run_head(source: Source<i32>, n: usize, mat: &StreamSystem) -> SinkValue<PrefixAndTail> {
  source.via(prefix_and_tail(n)).run_with(&head(), mat).expect("the stream runs")
}

/// `tail.to(Sink.fromSubscriber(subscriber)).run()`.
fn run_tail(tail: SubSource<i32>, subscriber: &Arc<TestSubscriber<i32>>, mat: &StreamSystem) {
  source_of(tail).run_with(&Sink::from_subscriber(subscriber.clone()), mat).expect("the tail runs");
}

/// `subscriber.expectSubscriptionAndComplete()`, which requests one element first
/// (`StreamTestKit.scala:689-707`).
fn expect_subscription_and_complete(subscriber: &TestSubscriber<i32>) {
  subscriber.expect_subscription().request(1).expect("request");
  subscriber.expect_complete();
}

/// `subscriber.expectSubscriptionAndError()`, which requests one element first (`StreamTestKit.scala:636-652`).
fn expect_subscription_and_error(subscriber: &TestSubscriber<i32>) -> StreamError {
  subscriber.expect_subscription().request(1).expect("request");
  subscriber.expect_error()
}

/// Runs `source.prefixAndTail(n)`, checks the prefix, and checks that the tail is empty.
fn assert_empty_tail(source: Source<i32>, n: usize, expected: &[i32]) {
  let mat = StreamSystem::with_attributes(small_buffers());
  let (prefix, tail) = await_result(&run_head(source, n, &mat));
  assert_eq!(prefix, expected);
  let subscriber = TestSubscriber::manual_probe();
  run_tail(tail, &subscriber, &mat);
  expect_subscription_and_complete(&subscriber);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// Splits `1 to 10` after `n` elements, and checks both parts. The tail is one group of `size` at most.
fn assert_split(n: usize, takes: &[i32], size: u64, rest: &[i32]) {
  let mat = StreamSystem::with_attributes(small_buffers());
  let (prefix, tail) = await_result(&run_head(range(1, 10), n, &mat));
  assert_eq!(prefix, takes);
  let group = source_of(tail).via(grouped(size)).run_with(&head(), &mat).expect("the tail runs");
  assert_eq!(await_result(&group), rest);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:37-45`.
#[test]
fn work_on_empty_input() {
  assert_empty_tail(Source::from_vec(Vec::new()), 10, &[]);
}

/// `FlowPrefixAndTailSpec.scala:47-55`.
#[test]
fn work_on_short_input() {
  assert_empty_tail(range(1, 3), 10, &[1, 2, 3]);
}

/// `FlowPrefixAndTailSpec.scala:57-66`.
#[test]
fn work_on_longer_inputs() {
  assert_split(5, &[1, 2, 3, 4, 5], 6, &[6, 7, 8, 9, 10]);
}

/// `FlowPrefixAndTailSpec.scala:68-77`.
#[test]
fn handle_zero_take_count() {
  assert_split(0, &[], 11, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
}

/// `FlowPrefixAndTailSpec.scala:90-99`.
#[test]
fn work_if_size_of_take_is_equal_to_stream_size() {
  assert_empty_tail(range(1, 10), 10, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
}

/// `FlowPrefixAndTailSpec.scala:101-122`. `:119` looks for the spec class in the JVM stack trace of the error.
/// A Rust error has no such trace.
#[test]
fn throw_if_tail_is_attempted_to_be_materialized_twice() {
  let mat = StreamSystem::with_attributes(small_buffers());
  let (prefix, tail) = await_result(&run_head(range(1, 3), 1, &mat));
  assert_eq!(prefix, [1]);

  let subscriber1 = TestSubscriber::probe();
  run_tail(tail.clone(), &subscriber1, &mat);
  subscriber1.request(1).expect_next(2);

  let subscriber2 = TestSubscriber::probe();
  run_tail(tail, &subscriber2, &mat);
  assert_eq!(
    expect_subscription_and_error(&subscriber2).to_string(),
    "Substream Source(TailSource) cannot be materialized more than once"
  );

  subscriber1.request(1).expect_next(3).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:124-144`.
#[test]
fn signal_error_if_substream_has_been_not_subscribed_in_time() {
  let timeout = SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 300);
  let mat = StreamSystem::with_attributes(small_buffers().and(&Attributes::from_attribute(timeout)));
  let (takes, tail) = await_result(&run_head(range(1, 2), 1, &mat));
  assert_eq!(takes, [1]);

  let subscriber = TestSubscriber::probe();
  sleep(dilated(Duration::from_secs(1)));

  run_tail(tail, &subscriber, &mat);
  assert_eq!(
    expect_subscription_and_error(&subscriber).to_string(),
    "Substream Source(TailSource) has not been materialized in 300 milliseconds"
  );
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:145-163`.
#[test]
fn not_fail_the_stream_if_substream_has_not_been_subscribed_in_time_and_the_timeout_is_noop() {
  let timeout = SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Noop, 1);
  let mat = StreamSystem::with_attributes(small_buffers().and(&Attributes::from_attribute(timeout)));
  let (takes, tail) = await_result(&run_head(range(1, 2), 1, &mat));
  assert_eq!(takes, [1]);

  let subscriber = TestSubscriber::probe();
  sleep(dilated(Duration::from_millis(200)));

  run_tail(tail, &subscriber, &mat);
  subscriber.expect_subscription().request(2).expect("request");
  subscriber.expect_next(2).expect_complete();
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:165-170`.
#[test]
fn shut_down_main_stage_if_substream_is_empty_even_when_not_subscribed() {
  let mat = StreamSystem::with_attributes(small_buffers());
  let (takes, _) = await_result(&run_head(Source::single(1), 1, &mat));
  assert_eq!(takes, [1]);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// The manual probes around `prefixAndTail(n)`, after the first request and the first element.
struct Probes {
  mat: StreamSystem,
  upstream: Arc<TestPublisher<i32>>,
  subscriber: Arc<TestSubscriber<PrefixAndTail>>,
  downstream: Arc<dyn Subscription>,
}

impl Probes {
  fn after_first_element(n: usize, demand: i64) -> Self {
    let mat = StreamSystem::with_attributes(small_buffers());
    let (upstream, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    Source::from_publisher(upstream.clone())
      .via(prefix_and_tail(n))
      .run_with(&Sink::from_subscriber(subscriber.clone()), &mat)
      .expect("the stream runs");
    upstream.expect_subscription();
    let downstream = subscriber.expect_subscription();
    downstream.request(demand).expect("request");
    upstream.expect_request();
    upstream.send_next(1);
    Self { mat, upstream, subscriber, downstream }
  }

  /// Takes the prefix, which completes the main stream, and subscribes to the tail.
  fn open_substream(&self) -> (Arc<TestSubscriber<i32>>, Arc<dyn Subscription>) {
    let (head, tail) = self.subscriber.expect_next_pf(|element| Some(element.clone()));
    assert_eq!(head, [1]);
    self.subscriber.expect_complete();
    let substream_subscriber = TestSubscriber::manual_probe();
    run_tail(tail, &substream_subscriber, &self.mat);
    let subscription = substream_subscriber.expect_subscription();
    (substream_subscriber, subscription)
  }
}

/// `FlowPrefixAndTailSpec.scala:172-188`.
#[test]
fn handle_on_error_when_no_substream_open() {
  let probes = Probes::after_first_element(3, 1);
  let error = StreamError::from_message("test");
  probes.upstream.send_error(error.clone());
  assert!(probes.subscriber.expect_error().same_instance(&error));
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:190-215`.
#[test]
fn handle_on_error_when_substream_is_open() {
  let probes = Probes::after_first_element(1, 1000);
  let (substream_subscriber, _subscription) = probes.open_substream();
  let error = StreamError::from_message("test");
  probes.upstream.send_error(error.clone());
  assert!(substream_subscriber.expect_error().same_instance(&error));
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:217-233`.
#[test]
fn handle_master_stream_cancellation() {
  let probes = Probes::after_first_element(3, 1);
  probes.downstream.cancel().expect("cancel");
  expect_cancellation(&probes.upstream);
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:235-259`.
#[test]
fn handle_substream_cancellation() {
  let probes = Probes::after_first_element(1, 1000);
  let (_substream_subscriber, subscription) = probes.open_substream();
  subscription.cancel().expect("cancel");
  expect_cancellation(&probes.upstream);
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowPrefixAndTailSpec.scala:274-289`.
#[test]
fn work_even_if_tail_subscriber_arrives_after_substream_completion() {
  let mat = StreamSystem::with_attributes(small_buffers());
  let publisher = TestPublisher::manual_probe();
  let subscriber = TestSubscriber::manual_probe();

  let value = run_head(Source::from_publisher(publisher.clone()), 1, &mat);
  publisher.expect_subscription();
  publisher.send_next(0);

  let (_, tail) = await_result(&value);
  let tail_publisher = source_of(tail).run_with(&Sink::as_publisher(false), &mat).expect("the tail runs");
  publisher.send_complete();

  tail_publisher.subscribe(subscriber.clone()).expect("subscribe");
  expect_subscription_and_complete(&subscriber);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}
