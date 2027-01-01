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
//! The `IdleTimeoutBidi` cases run in an actor system on a virtual clock ([`VirtualTimeSystem`]),
//! between the publisher and subscriber probes of the original. The subscription timeout cases wait
//! for `Source.asSubscriber`, which the kernel does not have yet.

extern crate fraktor_actor;

use std::{error::Error, fmt, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_kernel::kernel::{
  async_time::{
    timers::{
      BackpressureTimeoutStage, CompletionTimeoutStage, IdleTimeoutStage, InitialTimeoutStage, StreamTimeoutError,
      StreamTimeoutKind,
    },
    StageTimerRegistry,
  },
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{BidiFlow, GraphDsl, GraphFlow},
  stage::StageLogic,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{
  async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal},
  PublisherEvent, TestPublisher, TestSubscriber,
};

use super::virtual_time_system::VirtualTimeSystem;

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

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

fn hundred() -> Vec<Result<i32, StreamError>> {
  (1..=100).map(Ok).collect()
}

fn hundred_then_failure() -> Vec<Result<i32, StreamError>> {
  let mut elements = hundred();
  elements.push(Err(StreamError::from_error(Te("test"))));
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

/// `a[TE] shouldBe thrownBy { ... }`.
#[track_caller]
fn expect_te(outcome: Result<Vec<i32>, StreamError>) {
  let error = outcome.expect_err("TE");
  assert_eq!(error.downcast_ref().map(|Te(message)| *message), Some("test"), "{error:?}");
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
  expect_te(run_grouped(&mut probe));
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
  expect_te(run_grouped(&mut probe));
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
  expect_te(run_grouped(&mut probe));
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

// IdleTimeoutBidi

/// The four probes around `BidiFlow.bidirectionalIdleTimeout`.
struct BidiProbes {
  system: VirtualTimeSystem,
  up_write: Arc<TestPublisher<&'static str>>,
  up_read: Arc<TestSubscriber<i32>>,
  down_write: Arc<TestPublisher<i32>>,
  down_read: Arc<TestSubscriber<&'static str>>,
}

impl BidiProbes {
  fn run(timeout: Duration) -> Self {
    let (up_write, down_write) = (TestPublisher::probe(), TestPublisher::probe());
    let (up_read, down_read) = (TestSubscriber::probe(), TestSubscriber::probe());
    let mut b = GraphDsl::new();
    let (stage, mat) = BidiFlow::bidirectional_idle_timeout(timeout).add_to(&mut b).expect("the timeout");
    let (up_source, _) = Source::from_publisher(up_write.clone()).graph().add_to(&mut b).expect("upWrite");
    let (down_source, _) = Source::from_publisher(down_write.clone()).graph().add_to(&mut b).expect("downWrite");
    let (up_sink, _) = Sink::from_subscriber(up_read.clone()).graph().add_to(&mut b).expect("upRead");
    let (down_sink, _) = Sink::from_subscriber(down_read.clone()).graph().add_to(&mut b).expect("downRead");
    b.connect(up_source, stage.top().inlet()).expect("in1");
    b.connect(stage.top().outlet(), down_sink).expect("out1");
    b.connect(stage.bottom().outlet(), up_sink).expect("out2");
    b.connect(down_source, stage.bottom().inlet()).expect("in2");
    let system = VirtualTimeSystem::start();
    RunnableGraph::from_graph(b.build(mat).expect("a closed graph")).run(&system.materializer).expect("a stream");
    let mut probes = Self { system, up_write, up_read, down_write, down_read };
    probes.system.rest();
    probes
  }

  fn write_up(&mut self, element: &'static str) {
    self.up_write.send_next(element);
    self.system.rest();
    self.down_read.expect_next(element);
  }

  fn write_down(&mut self, element: i32) {
    self.down_write.send_next(element);
    self.system.rest();
    self.up_read.expect_next(element);
  }

  fn request(&mut self, n: i64) {
    self.up_read.request(n);
    self.down_read.request(n);
    self.system.rest();
  }
}

/// `expectCancellation`, which passes over the requests that came before.
fn expect_cancellation<T: Send + 'static>(publisher: &TestPublisher<T>) {
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
}

#[test]
fn idle_timeout_bidi_must_not_signal_error_in_simple_loopback_case_and_pass_through_elements_unmodified() {
  let loopback = BidiFlow::<i32, i32, i32, i32, _>::bidirectional_idle_timeout(secs(2)).join(GraphFlow::identity());
  let mut probe = AsyncTimeProbe::from_elements_via(hundred(), &Flow::from_graph(loopback));
  assert_eq!(run_grouped(&mut probe).expect("no timeout"), (1..=100).collect::<Vec<_>>());
}

#[test]
fn idle_timeout_bidi_must_not_signal_error_if_traffic_is_one_way() {
  let mut system = VirtualTimeSystem::start();
  let (upstream_writer, downstream_writer) = (TestPublisher::<i32>::probe(), TestPublisher::<&'static str>::probe());
  let upstream = Flow::from_sink_and_source_mat(
    Sink::<&'static str, _>::ignore(),
    Source::from_publisher(upstream_writer.clone()),
    Keep::left,
  );
  let downstream = Flow::from_sink_and_source_mat(
    Sink::<i32, _>::ignore(),
    Source::from_publisher(downstream_writer.clone()),
    Keep::left,
  );
  let assembly = upstream
    .graph()
    .clone()
    .join_bidi_mat(BidiFlow::bidirectional_idle_timeout(secs(2)), Keep::left)
    .join_mat(downstream.graph().clone(), |up, down| (up, down));
  let mut b = GraphDsl::new();
  let ((), mat) = assembly.add_to(&mut b).expect("the assembly");
  let closed = b.build(mat).expect("a closed graph");
  let (up_finished, down_finished) = RunnableGraph::from_graph(closed).run(&system.materializer).expect("a stream");
  system.rest();

  for _ in 0..3 {
    upstream_writer.send_next(1);
    system.advance(ms(1000));
  }
  assert!(!up_finished.is_completed() && !down_finished.is_completed());

  upstream_writer.send_complete();
  downstream_writer.send_complete();
  system.rest();
  // `Await.ready` takes a failure as well. The name of the case does not.
  assert!(matches!(up_finished.value(), Some(Ok(_))));
  assert!(matches!(down_finished.value(), Some(Ok(_))));
}

#[test]
fn idle_timeout_bidi_must_be_able_to_signal_timeout_once_no_traffic_on_either_sides() {
  let mut probes = BidiProbes::run(secs(2));
  // Enough for the whole test.
  probes.request(100);

  probes.write_up("DATA1");
  probes.system.advance(ms(1500));
  probes.write_down(1);
  probes.system.advance(ms(1500));
  probes.write_up("DATA2");
  probes.system.advance(ms(1000));
  probes.write_down(2);

  probes.system.advance(ms(500));
  probes.up_read.expect_no_message();
  probes.system.advance(secs(3));
  let (error1, error2) = (probes.up_read.expect_error(), probes.down_read.expect_error());
  assert_eq!(timeout_kind(&error1), Some(StreamTimeoutKind::Idle));
  assert_eq!(error1.to_string(), "No elements passed in the last 2 seconds.");
  assert!(error2.same_instance(&error1));

  expect_cancellation(&probes.up_write);
  expect_cancellation(&probes.down_write);
}

#[test]
fn idle_timeout_bidi_must_signal_error_to_all_outputs() {
  let mut probes = BidiProbes::run(secs(2));
  let te = StreamError::from_message("test");

  probes.up_write.send_error(te.clone());
  probes.system.rest();

  // `expect_error` takes the subscription first (`expectSubscriptionAndError`).
  assert!(probes.up_read.expect_error().same_instance(&te));
  assert!(probes.down_read.expect_error().same_instance(&te));
  expect_cancellation(&probes.down_write);
}

#[test]
fn idle_timeout_bidi_must_not_fail_before_timeout_elapses_from_stream_start() {
  let timeout = secs(1);
  let mut probes = BidiProbes::run(timeout);
  probes.request(1);

  probes.system.advance(timeout - ms(200));
  probes.up_read.expect_no_message();
  probes.down_read.expect_no_message();

  probes.up_write.send_complete();
  probes.down_write.send_complete();
  probes.system.rest();
  probes.up_read.expect_complete();
  probes.down_read.expect_complete();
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

// Not in `TimeoutsSpec.scala`: half of a timeout of one nanosecond is a check interval of zero, which the scheduler
// refuses in `preStart` (`Timers.scala:44-52,125,160`, `LightArrayRevolverScheduler.scala:127-128,242-246`).

fn is_refused(error: &StreamError) -> bool {
  matches!(error.downcast_ref(), Some(ScheduleError::InvalidPeriod(_)))
}

#[test]
fn a_timeout_without_a_check_interval_fails_at_the_start() {
  let timeout = Duration::from_nanos(1);
  assert!(is_refused(&AsyncTimeProbe::<i32, i32>::manual(idle_timeout(timeout)).expect_error()));
  assert!(is_refused(&AsyncTimeProbe::<i32, i32>::manual(backpressure_timeout(timeout)).expect_error()));

  let probes = BidiProbes::run(timeout);
  assert!(is_refused(&probes.up_read.expect_error()));
  assert!(is_refused(&probes.down_read.expect_error()));
}
