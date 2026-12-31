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

//! Port of `stream-tests/.../impl/FanoutPublisherBehaviorSpec.scala` (#1888, #4023).
//!
//! The case `fail active and late subscribers on abrupt materializer shutdown` runs the bare stage, which is not
//! public (`FanoutPublisherBehaviorSpec.scala:267-284`). It is in `fanout_publisher_bridge_stage_test.rs` of
//! `fraktor-stream-kernel`.

extern crate fraktor_actor;

use std::{panic::panic_any, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  boundary::Publisher,
  dsl::{Sink, Source},
  error::{NormalShutdownError, StreamError, SubscriptionTimeoutError},
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::MaybePromise, sink::SinkCompletion, MapStage},
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, StreamTestKit, TestPublisher, TestSink, TestSubscriber};

use super::{
  restart_streams::RestartLogs,
  stage_blueprint::{await_some, concat},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

type IntPublisher = Arc<dyn Publisher<i32>>;

/// Runs a case and expects that it leaves no stage behind (`StreamSpec.scala:46-73`).
fn all_stages_stop(case: impl FnOnce(&StreamMaterializer)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || case(&mat));
}

/// `Source.maybe[Int].toMat(Sink.asPublisher(true))(Keep.both).run()`.
fn maybe_publisher(mat: &StreamMaterializer) -> (MaybePromise<i32>, IntPublisher) {
  Source::maybe().to_mat(Sink::as_publisher(true), Keep::both).run(mat).expect("the stream runs")
}

/// `Source.fromPublisher(upstream).runWith(sink)` with a `TestPublisher.probe`.
fn probed_publisher(
  sink: &Sink<i32, IntPublisher>,
  mat: &StreamMaterializer,
) -> (Arc<TestPublisher<i32>>, IntPublisher) {
  let upstream = TestPublisher::probe();
  let publisher = run_with(&(upstream.clone() as IntPublisher), sink, mat);
  (upstream, publisher)
}

/// `Sink.asPublisher(true).withAttributes(Attributes.inputBuffer(initial, max))`.
fn buffered(initial: u32, max: u32) -> Sink<i32, IntPublisher> {
  Sink::as_publisher(true).with_attributes(Attributes::input_buffer(initial, max).expect("a valid buffer"))
}

/// `Sink.asPublisher(true).addAttributes(ActorAttributes.streamSubscriptionTimeout(300.millis, mode))`.
fn timing_out(mode: SubscriptionTimeoutMode) -> Sink<i32, IntPublisher> {
  let timeout = u64::try_from(dilated(Duration::from_millis(300)).as_millis()).expect("milliseconds");
  let attributes = Attributes::none().and_attribute(SubscriptionTimeoutAttribute::new(mode, timeout));
  Sink::as_publisher(true).add_attributes(attributes)
}

/// `Source.fromPublisher(publisher).runWith(sink)`.
fn run_with<Mat: Send + 'static>(publisher: &IntPublisher, sink: &Sink<i32, Mat>, mat: &StreamMaterializer) -> Mat {
  Source::from_publisher(publisher.clone()).run_with(sink, mat).expect("the stream runs")
}

fn ignore(publisher: &IntPublisher, mat: &StreamMaterializer) -> SinkCompletion {
  run_with(publisher, &Sink::ignore(), mat)
}

fn probe(publisher: &IntPublisher, mat: &StreamMaterializer) -> Arc<TestSubscriber<i32>> {
  run_with(publisher, &TestSink::probe(), mat)
}

fn subscribe(publisher: &IntPublisher) -> Arc<TestSubscriber<i32>> {
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");
  subscriber
}

/// `future.failed.futureValue shouldBe boom`, which compares references.
#[track_caller]
fn expect_failure(future: &SinkCompletion, boom: &StreamError) {
  let error = await_some("the failure", || future.value()).expect_err("the stream fails");
  assert!(error.same_instance(boom), "expected {boom:?}, got {error:?}");
}

#[track_caller]
fn expect_success(future: &SinkCompletion) {
  await_some("the completion", || future.value()).expect("the stream completes");
}

/// `Source.fromPublisher(publisher).runWith(Sink.seq).futureValue should ===(Nil)`.
#[track_caller]
fn expect_late_completion(publisher: &IntPublisher, mat: &StreamMaterializer) {
  let elements = run_with(publisher, &Sink::seq(), mat);
  let elements = await_some("the elements", || elements.value()).expect("the stream completes");
  assert_eq!(elements, Vec::<i32>::new());
}

/// `Source.fromPublisher(publisher).runWith(Sink.head).failed`.
#[track_caller]
fn late_failure(publisher: &IntPublisher, mat: &StreamMaterializer) -> StreamError {
  let element = run_with(publisher, &Sink::head(), mat);
  await_some("the failure", || element.value()).expect_err("the stream fails")
}

/// `Source.fromPublisher(publisher).runWith(Sink.head).failed.futureValue should ===(NormalShutdownReason)`.
#[track_caller]
fn expect_normal_shutdown(publisher: &IntPublisher, mat: &StreamMaterializer) {
  let error = late_failure(publisher, mat);
  assert!(error.downcast_ref::<NormalShutdownError>().is_some(), "unexpected error: {error:?}");
}

fn expect_cancellation(upstream: &TestPublisher<i32>) {
  while upstream.expect_event() != PublisherEvent::CancelSubscription {}
}

/// `expectNoMessage()`, which waits for `expect-no-message-default`.
#[track_caller]
fn expect_silence(subscriber: &TestSubscriber<i32>) {
  assert!(subscriber.receive_within(Duration::from_millis(100)).is_empty(), "a signal beyond the buffer");
}

// --- "Sink.asPublisher(fanout = true) must" ---

// "surface upstream failure to late subscribers without subscriptions"
// `FanoutPublisherBehaviorSpec.scala:45-51`
#[test]
fn surface_upstream_failure_to_late_subscribers_without_subscriptions() {
  all_stages_stop(|mat| {
    let boom = StreamError::from_message("boom");
    let (promise, publisher) = maybe_publisher(mat);
    assert!(promise.try_failure(boom.clone()));

    expect_failure(&ignore(&publisher, mat), &boom);
  });
}

// "propagate upstream failure to active and late subscribers"
// `FanoutPublisherBehaviorSpec.scala:53-61`
#[test]
fn propagate_upstream_failure_to_active_and_late_subscribers() {
  all_stages_stop(|mat| {
    let boom = StreamError::from_message("boom");
    let (promise, publisher) = maybe_publisher(mat);
    let running = ignore(&publisher, mat);
    assert!(promise.try_failure(boom.clone()));

    expect_failure(&running, &boom);
    expect_failure(&ignore(&publisher, mat), &boom);
  });
}

// "propagate upstream failure to all active subscribers"
// `FanoutPublisherBehaviorSpec.scala:63-73`
#[test]
fn propagate_upstream_failure_to_all_active_subscribers() {
  all_stages_stop(|mat| {
    let boom = StreamError::from_message("boom");
    let (promise, publisher) = maybe_publisher(mat);
    let running1 = ignore(&publisher, mat);
    let running2 = ignore(&publisher, mat);
    assert!(promise.try_failure(boom.clone()));

    expect_failure(&running1, &boom);
    expect_failure(&running2, &boom);
    expect_failure(&ignore(&publisher, mat), &boom);
  });
}

// "complete late subscribers after completed upstream without subscriptions"
// `FanoutPublisherBehaviorSpec.scala:75-80`
#[test]
fn complete_late_subscribers_after_completed_upstream_without_subscriptions() {
  all_stages_stop(|mat| {
    let (promise, publisher) = maybe_publisher(mat);
    assert!(promise.try_success(None));

    expect_late_completion(&publisher, mat);
  });
}

// "complete active and late subscribers after completed upstream"
// `FanoutPublisherBehaviorSpec.scala:82-90`
#[test]
fn complete_active_and_late_subscribers_after_completed_upstream() {
  all_stages_stop(|mat| {
    let (promise, publisher) = maybe_publisher(mat);
    let completed = ignore(&publisher, mat);

    assert!(promise.try_success(None));

    expect_success(&completed);
    expect_late_completion(&publisher, mat);
  });
}

// "complete multiple active subscribers after completed upstream"
// `FanoutPublisherBehaviorSpec.scala:92-101`
#[test]
fn complete_multiple_active_subscribers_after_completed_upstream() {
  all_stages_stop(|mat| {
    let (promise, publisher) = maybe_publisher(mat);
    let completed1 = ignore(&publisher, mat);
    let completed2 = ignore(&publisher, mat);
    assert!(promise.try_success(None));

    expect_success(&completed1);
    expect_success(&completed2);
    expect_late_completion(&publisher, mat);
  });
}

// "keep remaining subscribers running when one of multiple subscriptions cancels before upstream completes"
// `FanoutPublisherBehaviorSpec.scala:103-126`
#[test]
fn keep_remaining_subscribers_running_when_one_cancels_before_upstream_completes() {
  all_stages_stop(|mat| {
    let (upstream, publisher) = probed_publisher(&buffered(1, 1), mat);
    let cancelling_subscriber = probe(&publisher, mat);
    let remaining_subscriber = probe(&publisher, mat);

    let cancelling_subscription = cancelling_subscriber.expect_subscription();
    let remaining_subscription = remaining_subscriber.expect_subscription();

    upstream.expect_request();
    remaining_subscription.request(2).expect("request");
    cancelling_subscription.cancel().expect("cancel");

    upstream.send_next(1);
    remaining_subscriber.expect_next(1);
    upstream.expect_request();
    upstream.send_next(2);
    remaining_subscriber.expect_next(2);
    upstream.send_complete();
    remaining_subscriber.expect_complete();
    expect_late_completion(&publisher, mat);
  });
}

// "deliver the same elements to concurrent active subscribers"
// `FanoutPublisherBehaviorSpec.scala:128-154`
#[test]
fn deliver_the_same_elements_to_concurrent_active_subscribers() {
  all_stages_stop(|mat| {
    let (upstream, publisher) = probed_publisher(&buffered(4, 4), mat);
    let subscriber1 = probe(&publisher, mat);
    let subscriber2 = probe(&publisher, mat);

    subscriber1.request(3);
    subscriber2.request(3);

    upstream.expect_request();
    upstream.send_next(1);
    upstream.send_next(2);
    upstream.send_next(3);

    subscriber1.expect_next(1).expect_next(2).expect_next(3);
    subscriber2.expect_next(1).expect_next(2).expect_next(3);

    upstream.send_complete();
    subscriber1.expect_complete();
    subscriber2.expect_complete();
  });
}

// "bound subscriber lag while readers join and the oldest readers cancel"
// `FanoutPublisherBehaviorSpec.scala:156-187`
#[test]
fn bound_subscriber_lag_while_readers_join_and_oldest_readers_cancel() {
  all_stages_stop(|mat| {
    let (start, publisher) = Source::maybe()
      .via(concat(Source::from_vec((1..=16).collect())))
      .to_mat(buffered(1, 4), Keep::both)
      .run(mat)
      .expect("the stream runs");
    let fast = subscribe(&publisher);
    fast.expect_subscription().request(i64::MAX).expect("request");
    let slow = subscribe(&publisher);
    let slow_subscription = slow.expect_subscription();
    assert!(start.try_success(None));

    fast.expect_next_n_elements(1..=4);
    expect_silence(&fast);
    slow_subscription.request(1).expect("request");
    slow.expect_next(1);
    fast.expect_next(5);

    let joining = subscribe(&publisher);
    let joining_subscription = joining.expect_subscription();
    joining_subscription.request(1).expect("request");
    joining.expect_next(2);
    slow_subscription.cancel().expect("cancel");
    fast.expect_next(6);
    expect_silence(&fast);
    joining_subscription.cancel().expect("cancel");
    fast.expect_next_n_elements(7..=16);
    fast.expect_complete();
  });
}

// "shut down late subscribers normally after buffered active subscribers drain a completed upstream"
// `FanoutPublisherBehaviorSpec.scala:189-216`
#[test]
fn shut_down_late_subscribers_normally_after_buffered_active_subscribers_drain_completed_upstream() {
  all_stages_stop(|mat| {
    let (upstream, publisher) = probed_publisher(&buffered(4, 4), mat);
    let fast_subscriber = probe(&publisher, mat);
    let slow_subscriber = probe(&publisher, mat);

    fast_subscriber.request(2);
    let slow_subscription = slow_subscriber.expect_subscription();

    upstream.expect_request();
    upstream.send_next(1);
    upstream.send_next(2);
    upstream.send_complete();

    fast_subscriber.expect_next(1).expect_next(2).expect_complete();

    slow_subscription.request(2).expect("request");
    slow_subscriber.expect_next(1).expect_next(2).expect_complete();

    expect_normal_shutdown(&publisher, mat);
  });
}

// "shut down normally when the last subscriber fails downstream"
// `FanoutPublisherBehaviorSpec.scala:218-230`
#[test]
fn shut_down_normally_when_last_subscriber_cancels_or_fails_downstream() {
  all_stages_stop(|mat| {
    let (upstream, publisher) = probed_publisher(&Sink::as_publisher(true), mat);
    let boom = StreamError::from_message("boom");

    let thrown = boom.clone();
    let failing = MapStage::new(move |_: i32| -> i32 { panic_any(thrown.clone()) });
    let failed = Source::from_publisher(publisher.clone()).via_stage(failing).run_with(&Sink::ignore(), mat);
    upstream.expect_request();
    upstream.send_next(1);
    expect_failure(&failed.expect("the stream runs"), &boom);
    expect_cancellation(&upstream);
    expect_normal_shutdown(&publisher, mat);
  });
}

// "fail with SubscriptionTimeoutException on subscriber timeout"
// `FanoutPublisherBehaviorSpec.scala:232-245`
#[test]
fn fail_with_subscription_timeout_exception_on_subscriber_timeout() {
  all_stages_stop(|mat| {
    let (upstream, publisher) = probed_publisher(&timing_out(SubscriptionTimeoutMode::Cancel), mat);
    expect_cancellation(&upstream);

    let error = late_failure(&publisher, mat);
    assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "unexpected error: {error:?}");
    assert!(error.to_string().contains("Subscription timeout expired"), "unexpected message: {error}");
  });
}

// "continue accepting subscribers after WarnTermination timeout"
// `FanoutPublisherBehaviorSpec.scala:247-263`
#[test]
fn continue_accepting_subscribers_after_warn_termination_timeout() {
  const WARNING: &str = "Subscription timeout for";
  let mut streams = StreamSystem::start();
  let logs = RestartLogs::attach(&mut streams);
  let mat = StreamMaterializer::clone(&streams);
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (upstream, publisher) = probed_publisher(&timing_out(SubscriptionTimeoutMode::Warn), &mat);
    logs.hold(&mut streams, LogLevel::Warning, WARNING, 1);

    let subscriber = probe(&publisher, &mat);
    subscriber.request(1);
    upstream.expect_request();
    upstream.send_next(42);
    subscriber.expect_next(42);
    upstream.send_complete();
    subscriber.expect_complete();
    logs.hold(&mut streams, LogLevel::Warning, WARNING, 1);
  });
}
