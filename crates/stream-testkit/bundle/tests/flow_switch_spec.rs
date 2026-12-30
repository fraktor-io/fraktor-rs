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

//! Port of `stream-tests/.../scaladsl/FlowSwitchSpec.scala` (Pekko v2.0.0).
//!
//! `Flow` has no `switchMap` yet, so [`switch_map`] wires `map(f).via(new Switch)` (`Flow.scala:2898-2899`).
//! The kernel has no `Source.tick` and no `Source.never` either. [`tick`] and [`never`] stand in for them.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::{TimerHandler, TimerKey},
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment},
  operators::{basic_sources_sinks::TakeLastSink, switch_map::SwitchStage, AccumulateStage, MapStage},
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, StreamTestKit, TestPublisher, TestSink, TestSubscriber};

use super::{
  from_materialization_spec::{await_some, await_value, head, sink_of},
  restart_streams::Te,
  stage_blueprint::StageBlueprint,
  stream_system::StreamSystem,
};

const OUT: OutletId = OutletId::new(0);

/// `switchMap(f)`.
fn switch_map<I: Send + 'static, O: Send + 'static>(
  f: impl Fn(I) -> Result<Source<O>, StreamError> + Send + Sync + 'static,
) -> Flow<I, O, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(MapStage::try_new(f))).via_stage(SwitchStage::new())
}

/// `switchMap(identity)`.
fn switch<O: Send + 'static>() -> Flow<Source<O>, O, NotUsed> {
  switch_map(Ok)
}

struct IgnoreDemand;

impl OutHandler for IgnoreDemand {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A source with one stage, whose logic `create` makes.
fn source_with<T: Send + 'static>(
  create: impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<StageLogic, StreamError> + Send + Sync + 'static,
) -> Source<T> {
  let stage = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::new(stage, 0),
    move |ins, outs, cx| create(ins, outs, cx).map(|logic| (logic, NotUsed)),
  );
  Source::from_graph(GraphFragment::from_stage(stage))
}

/// `Source.never`.
fn never<T: Send + 'static>() -> Source<T> {
  source_with(|ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(IgnoreDemand));
    Ok(logic)
  })
}

struct PushTick(i32);

impl TimerHandler for PushTick {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) {
      cx.push(OUT, self.0).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

/// `Source.tick(0.millis, interval, element)` without its `Cancellable` (`GraphStages.scala:244-283`).
fn tick(interval: Duration, element: i32) -> Source<i32> {
  source_with(move |ins, outs, cx| {
    let (stage_id, registry) = (cx.stage_id().expect("a stage id"), cx.env().timers().expect("stage timers"));
    let mut logic = StageLogic::new(ins, outs);
    let timers = registry.stage_timers(stage_id);
    logic.set_pre_start(move |_| {
      timers.schedule_with_fixed_delay(TimerKey::STAGE, Duration::ZERO, interval).map_err(StreamError::from_error)
    });
    logic.set_out_handler(0, Box::new(IgnoreDemand));
    registry.install(&mut logic, stage_id, Box::new(PushTick(element)));
    Ok(logic)
  })
}

/// Pushes the attributes that the stage inherits, and completes.
struct PushAttributes(Attributes);

impl OutHandler for PushAttributes {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OUT, self.0.clone()).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

/// `attributesSource` (`FlowSwitchSpec.scala:285-299`).
fn attributes_source() -> Source<Attributes> {
  source_with(|ins, outs, cx| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(PushAttributes(cx.inherited().clone())));
    Ok(logic)
  })
}

/// `publisher.expectCancellation()`, which skips other messages (`StreamTestKit.scala:1121-1124`).
pub(crate) fn expect_cancellation<T: Send + 'static>(publisher: &TestPublisher<T>) {
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
}

/// `source.runWith(Sink.seq).futureValue`.
fn collected<T: Clone + Send + 'static>(source: &Source<T>) -> Vec<T> {
  let mat = StreamSystem::start();
  let seq = source.run_with(&sink_of(TakeLastSink::new(usize::MAX)), &mat).expect("the stream runs");
  let elements = await_value(&seq).expect("a completed stream");
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
  elements
}

/// `intercept[TestFailedException](source.runWith(Sink.head).futureValue).cause.get should ===(ex)`.
fn assert_fails_with(source: &Source<i32>, ex: &StreamError) {
  let mat = StreamSystem::start();
  let first = source.run_with(&head(), &mat).expect("the stream runs");
  let error = await_value(&first).expect_err("a failed stream");
  assert!(error.same_instance(ex), "expected {ex}, got {error}");
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

fn buh() -> StreamError {
  StreamError::from_message("buh")
}

/// The main publisher and the downstream probe of `TestSource().switchMap(identity).toMat(TestSink())`.
struct Probes<T> {
  mat: StreamSystem,
  main: Arc<TestPublisher<Source<T>>>,
  probe: Arc<TestSubscriber<T>>,
}

impl<T: Send + 'static> Probes<T> {
  fn run() -> Self {
    let (mat, main) = (StreamSystem::start(), TestPublisher::probe());
    let switched = Source::from_publisher(main.clone()).via(switch());
    let probe = switched.run_with(&TestSink::probe(), &mat).expect("the stream runs");
    Self { mat, main, probe }
  }

  fn next_substream(&self) -> Arc<TestPublisher<T>> {
    let publisher = TestPublisher::probe();
    self.main.send_next(Source::from_publisher(publisher.clone()));
    publisher
  }

  /// `probe.expectNoMessage()`, which waits for `expect-no-message-default`.
  fn expect_no_message(&self) {
    assert!(self.probe.receive_within(NO_MESSAGE).is_empty(), "the downstream probe got a message");
  }

  /// `for (_ <- 0L until mainPub.expectRequest()) mainPub.sendNext(source)`.
  fn answer_request(&self, source: impl Fn() -> Source<T>) {
    for _ in 0..self.main.expect_request() {
      self.main.send_next(source());
    }
  }
}

/// `pekko.actor.testkit.expect-no-message-default`.
const NO_MESSAGE: Duration = Duration::from_millis(100);

/// `FlowSwitchSpec.scala:42-48`.
#[test]
fn wait_for_the_last_substream_to_complete() {
  let pairs = |x: i32| Source::from_vec(vec![1, 2, 3]).via(Flow::from_function(move |y| (x, y)));
  let elements = collected(&Source::from_vec(vec![1, 2, 3]).via(switch_map(move |x| Ok(pairs(x)))));
  assert_eq!(elements[elements.len().saturating_sub(3)..], [(3, 1), (3, 2), (3, 3)]);
}

/// `FlowSwitchSpec.scala:50-56`.
#[test]
fn not_wait_for_the_previous_non_last_substream_to_complete() {
  let sources = Source::from_vec(vec![never(), Source::from_vec(vec![1, 2])]);
  assert_eq!(collected(&sources.via(switch())), [1, 2]);
}

/// `FlowSwitchSpec.scala:60-65`.
#[test]
fn not_behave_differently_for_substreams_single_and_list() {
  let via = |create: fn(i32) -> Source<i32>| {
    collected(&Source::from_vec(vec![0, 1, 2, 3]).via(switch_map(move |x| Ok(create(x)))))
  };
  assert_eq!(via(Source::single), via(|x| Source::from_vec(vec![x])));
}

/// `FlowSwitchSpec.scala:67-84`.
#[test]
fn complete_if_upstream_completes_after_last_substream() {
  let probes = Probes::<i32>::run();
  probes.probe.request(1);

  for _ in 0..2 {
    let substream = probes.next_substream();
    substream.expect_subscription();
    substream.send_complete();
  }
  probes.expect_no_message();
  probes.main.send_complete();
  probes.probe.expect_complete();
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowSwitchSpec.scala:87-92`.
#[test]
fn propagate_early_failure_from_main_stream() {
  let ex = buh();
  let failed = Source::failed(ex.clone()).via(switch_map(|i: i32| Ok(Source::single(i))));
  assert_fails_with(&failed, &ex);
}

/// `FlowSwitchSpec.scala:95-101`. `Flow::prepend` joins the sources as `++` does.
#[test]
fn propagate_late_failure_from_main_stream() {
  let ex = buh();
  let main = Source::failed(ex.clone()).via(Flow::prepend(Source::from_vec(vec![never(), never()])));
  assert_fails_with(&main.via(switch()), &ex);
}

/// `FlowSwitchSpec.scala:104-109`.
#[test]
fn propagate_failure_from_map_function() {
  let ex = buh();
  let thrown = ex.clone();
  let mapped = switch_map(move |i| if i == 3 { Err(thrown.clone()) } else { Ok(never()) });
  assert_fails_with(&Source::from_vec(vec![1, 2, 3]).via(mapped), &ex);
}

/// `FlowSwitchSpec.scala:112-117`.
#[test]
fn bubble_up_substream_exceptions() {
  let ex = buh();
  let sources = Source::from_vec(vec![never(), never(), Source::failed(ex.clone())]);
  assert_fails_with(&sources.via(switch()), &ex);
}

/// `FlowSwitchSpec.scala:120-137`. `createLogic` returns the error that the original throws.
#[test]
fn bubble_up_substream_materialization_exception() {
  let mat_fail = StreamError::from_error(Te("fail!"));
  let thrown = mat_fail.clone();
  let failing_inner_mat = source_with::<String>(move |_, _, _| Err(thrown.clone()));
  let mat = StreamSystem::start();
  let switched = Source::single(()).via(switch_map(move |()| Ok(failing_inner_mat.clone())));
  let result = switched.run_with(&Sink::ignore(), &mat).expect("the stream runs");
  let error = await_some(|| result.value()).expect_err("a failed stream");
  assert!(error.same_instance(&mat_fail), "expected {mat_fail}, got {error}");
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowSwitchSpec.scala:140-152`.
#[test]
fn cancel_substream_when_failing_from_main_stream() {
  let probes = Probes::<i32>::run();
  probes.probe.request(1);
  let sub_pub = probes.next_substream();
  sub_pub.expect_request();

  probes.main.send_error(buh());
  expect_cancellation(&sub_pub);
  StreamTestKit::assert_all_stages_stopped(&probes.mat, || ());
}

/// `FlowSwitchSpec.scala:154-167`.
#[test]
fn cancel_previous_substream_when_failing_map_function() {
  let (mat, p) = (StreamSystem::start(), TestPublisher::probe());
  let (first, ex) = (Source::<i32>::from_publisher(p.clone()), buh());
  tick(Duration::from_millis(100), 1)
    .via_stage(AccumulateStage::scan(1, |sum: &mut i32, element: i32| *sum += element))
    .via(switch_map(move |sum| match sum {
      | 1 => Ok(first.clone()),
      | 2 => Err(ex.clone()),
      | other => panic!("no case for {other}"),
    }))
    .run_with(&sink_of(TakeLastSink::<i32>::new(usize::MAX)), &mat)
    .expect("the stream runs");
  expect_cancellation(&p);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowSwitchSpec.scala:170-179`. `Flow::prepend` joins the sources as `++` does.
#[test]
fn cancel_substream_when_being_cancelled() {
  let (mat, p) = (StreamSystem::start(), TestPublisher::<i32>::probe());
  let sources = never().via(Flow::prepend(Source::from_vec(vec![Source::from_publisher(p.clone())])));
  let sink = sources.via(switch()).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  sink.request(1);
  p.expect_request();
  sink.cancel();
  expect_cancellation(&p);
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowSwitchSpec.scala:181-198`.
#[test]
fn cancel_previous_substream_once_a_next_substream_arrives() {
  let probes = Probes::<i32>::run();
  probes.probe.request(1);

  let sub_pub1 = probes.next_substream();
  sub_pub1.expect_subscription();
  let sub_pub2 = probes.next_substream();
  expect_cancellation(&sub_pub1);
  sub_pub2.expect_subscription();
}

/// `FlowSwitchSpec.scala:201-212`.
#[test]
fn propagate_attributes_to_inner_streams() {
  let mat = StreamSystem::start();
  let first = Source::single(attributes_source().add_attributes(Attributes::name("inner")))
    .via(switch())
    .add_attributes(Attributes::name("outer"))
    .run_with(&head(), &mat)
    .expect("the stream runs");
  let attributes = await_value(&first).expect("the attributes");
  let names = attributes.filtered::<NameAttribute>();
  let index_of = |wanted: &str| names.iter().position(|name| name.name() == wanted).expect("an inherited name");
  assert!(index_of("inner") < index_of("outer"));
  StreamTestKit::assert_all_stages_stopped(&mat, || ());
}

/// `FlowSwitchSpec.scala:214-244`.
#[test]
fn respect_backpressure_when_emitting_items_from_substream_that_is_faster_than_downstream() {
  let probes = Probes::<i64>::run();
  let sub_pub1 = probes.next_substream();
  probes.probe.request(1);
  let n_requests = sub_pub1.expect_request();
  assert!(n_requests >= 1);

  for x in 1..=n_requests {
    sub_pub1.send_next(x);
  }

  assert!(sub_pub1.receive_within(NO_MESSAGE).is_empty(), "the substream got a message");

  probes.probe.expect_next(1);
  probes.expect_no_message();

  // End of backpressure.
  probes.probe.request(n_requests - 1);
  for x in 2..=n_requests {
    probes.probe.expect_next(x);
  }
}

/// `FlowSwitchSpec.scala:246-277`.
#[test]
fn never_backpressure_to_upstream() {
  let probes = Probes::<i32>::run();
  for _ in 0..10 {
    probes.answer_request(|| Source::single(-1));
    probes.answer_request(never);
  }

  let requests = probes.main.expect_request();
  probes.main.send_next(Source::from_vec(vec![1, 2]));
  probes.probe.request(1);
  probes.probe.expect_next(1);
  probes.expect_no_message();
  for _ in 0..requests - 1 {
    probes.main.send_next(never());
  }
  probes.expect_no_message();
  probes.probe.request(1);
  for _ in 0..10 {
    probes.answer_request(never);
  }
  probes.expect_no_message();
  probes.main.send_next(Source::single(3));
  probes.probe.expect_next(3);
}
