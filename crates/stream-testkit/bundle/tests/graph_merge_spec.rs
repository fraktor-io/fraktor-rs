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

//! Port of `stream-tests/.../scaladsl/GraphMergeSpec.scala` with the `commonTests` of
//! `BaseTwoStreamsSetup` (#1891).
//!
//! `TestSubscriber` probes become `GraphSinkProbe`s that request one element at a time. The two
//! `pending` cases of the original (`work with one immediately/delayed failed and one nonempty
//! publisher`) stay pending under #1891.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{junction::Merge, GraphDsl, GraphStage},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::harness::{
  GraphTwoStreamsPublisher as Publisher, GraphTwoStreamsSetup as Setup,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe, GraphVecSource};

const LIMIT: usize = 10_000;

fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let merge = b.add(Merge::<i32>::new(2, false).unwrap());
  (merge.in_port(0), merge.in_port(1), merge.outlet())
}

fn next(value: i32) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(Setup::SUBSCRIBER.into(), value.to_string())
}

fn complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(Setup::SUBSCRIBER.into())
}

fn error() -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(Setup::SUBSCRIBER.into(), Publisher::test_exception())
}

struct MapStage {
  f: fn(i32) -> i32,
}

struct MapIn {
  f: fn(i32) -> i32,
}

impl InHandler for MapIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i32 = cx.grab(InletId::new(0))?;
    cx.push(OutletId::new(0), (self.f)(value)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

struct MapOut;

impl OutHandler for MapOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

impl GraphStage for MapStage {
  type Mat = NotUsed;
  type Shape = FlowShape<i32, i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(MapIn { f: self.f }));
    logic.set_out_handler(0, Box::new(MapOut));
    Ok((logic, NotUsed))
  }
}

fn values(events: &[InterpreterTestEvent]) -> Vec<i32> {
  events
    .iter()
    .filter_map(|event| match event {
      | InterpreterTestEvent::OnNext(_, value) => value.parse().ok(),
      | _ => None,
    })
    .collect()
}

#[test]
fn work_in_the_happy_case() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let source1 = b.add(GraphVecSource::new(0..=3));
  let source2 = b.add(GraphVecSource::new(4..=9));
  let source3 = b.add(GraphVecSource::<i32>::new([]));
  let m1 = b.add(Merge::<i32>::new(2, false).unwrap());
  let m2 = b.add(Merge::<i32>::new(2, false).unwrap());
  let double = b.add(MapStage { f: |x| x * 2 });
  let halve_and_inc = b.add(MapStage { f: |x| x / 2 + 1 });
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(source1, m1.in_port(0)).unwrap();
  b.connect(m1.outlet(), double.inlet()).unwrap();
  b.connect(double.outlet(), m2.in_port(0)).unwrap();
  b.connect(m2.outlet(), halve_and_inc.inlet()).unwrap();
  b.connect(halve_and_inc.outlet(), probe).unwrap();
  b.connect(source2, m1.in_port(1)).unwrap();
  b.connect(source3, m2.in_port(1)).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  let mut events = Vec::new();
  for _ in 0..10 {
    kit.request_downstream(probe.stage(), LIMIT);
    events.extend(kit.last_events());
  }
  let collected = values(&events);
  assert_eq!(collected.iter().copied().filter(|v| *v <= 4).collect::<Vec<_>>(), (1..=4).collect::<Vec<_>>());
  assert_eq!(collected.iter().copied().filter(|v| *v >= 5).collect::<Vec<_>>(), (5..=10).collect::<Vec<_>>());
  assert_eq!(collected.len(), 10);
  assert_eq!(events.last(), Some(&InterpreterTestEvent::OnComplete("probe".into())));
}

#[test]
fn work_with_one_way_merge() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(1..=3));
  let merge = b.add(Merge::<i32>::new(1, false).unwrap());
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(source, merge.in_port(0)).unwrap();
  b.connect(merge.outlet(), probe).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  for _ in 0..3 {
    kit.request_downstream(probe.stage(), LIMIT);
  }
  assert_eq!(values(&kit.last_events()), vec![1, 2, 3]);
}

#[test]
fn work_with_n_way_merge() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let merge = b.add(Merge::<i32>::new(6, false).unwrap());
  for (index, elements) in [vec![1], vec![2], vec![3], vec![4], vec![5], vec![]].into_iter().enumerate() {
    let source = b.add(GraphVecSource::new(elements));
    b.connect(source, merge.in_port(index)).unwrap();
  }
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(merge.outlet(), probe).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  let mut events = Vec::new();
  for _ in 0..5 {
    kit.request_downstream(probe.stage(), LIMIT);
    events.extend(kit.last_events());
  }
  let mut collected = values(&events);
  collected.sort_unstable();
  assert_eq!(collected, vec![1, 2, 3, 4, 5]);
  assert_eq!(events.last(), Some(&InterpreterTestEvent::OnComplete("probe".into())));
}

#[test]
fn work_with_two_immediately_completed_publishers() {
  assert_eq!(*Setup::new(Publisher::Completed, Publisher::Completed, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_delayed_completed_publishers() {
  assert_eq!(*Setup::new(Publisher::SoonToComplete, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_delayed_completed_publisher() {
  assert_eq!(*Setup::new(Publisher::Completed, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_eq!(*Setup::new(Publisher::Failed, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_eq!(*Setup::new(Publisher::SoonToFail, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_1() {
  assert_eq!(*Setup::new(Publisher::SoonToFail, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_2() {
  assert_eq!(*Setup::new(Publisher::Failed, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

fn expect_one_to_four(left: Publisher, right: Publisher) {
  let mut setup = Setup::new(left, right, fixture);
  assert_eq!(*setup.request_n(4), vec![next(1), next(2), next(3), next(4), complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::Completed, Publisher::Nonempty(vec![1, 2, 3, 4]));
  expect_one_to_four(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::Completed);
}

#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::SoonToComplete, Publisher::Nonempty(vec![1, 2, 3, 4]));
  expect_one_to_four(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::SoonToComplete);
}

// Upstream leaves this case `pending` as nondeterministic. Merge fails the stage on the failed input,
// so the observable envelope is an in-order prefix of the nonempty input followed by the error.
fn expect_prefix_then_error(events: DropOneByOne<Vec<InterpreterTestEvent>>) {
  let error_at = events.iter().position(|event| *event == error()).expect("error is signalled");
  assert_eq!(error_at, events.len() - 1, "nothing follows the error: {events:?}");
  let prefix: Vec<_> = (1..=4).map(next).take(error_at).collect();
  assert_eq!(events[..error_at], prefix[..], "elements before the error come in order: {events:?}");
}

#[test]
fn one_immediately_failed_and_one_nonempty_publisher_fail_after_an_in_order_prefix() {
  expect_prefix_then_error(Setup::new(Publisher::Failed, Publisher::Nonempty(vec![1, 2, 3, 4]), fixture).request_n(4));
  expect_prefix_then_error(Setup::new(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::Failed, fixture).request_n(4));
}

#[test]
fn one_delayed_failed_and_one_nonempty_publisher_fail_after_an_in_order_prefix() {
  expect_prefix_then_error(
    Setup::new(Publisher::SoonToFail, Publisher::Nonempty(vec![1, 2, 3, 4]), fixture).request_n(4),
  );
  expect_prefix_then_error(
    Setup::new(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::SoonToFail, fixture).request_n(4),
  );
}

#[test]
fn pass_along_early_cancellation() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let up1 = b.add(GraphSourceProbe::<i32>::new("up1", log.clone()));
  let up2 = b.add(GraphSourceProbe::<i32>::new("up2", log.clone()));
  let merge = b.add(Merge::<i32>::new(2, false).unwrap());
  let down = b.add(GraphSinkProbe::<i32>::new("down", log.clone()));
  b.connect(up1, merge.in_port(0)).unwrap();
  b.connect(up2, merge.in_port(1)).unwrap();
  b.connect(merge.outlet(), down).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  kit.cancel_downstream(down.stage(), None, LIMIT);
  let events = kit.last_events();
  assert!(events.contains(&InterpreterTestEvent::Cancel("up1".into(), None)));
  assert!(events.contains(&InterpreterTestEvent::Cancel("up2".into(), None)));
}

/// `Merge` with `eagerComplete` cancels every inlet once one upstream finishes, and still emits an
/// element that a completed inlet holds (`Graph.scala:128-143,162-170`). No upstream case covers
/// this order.
#[test]
fn emit_the_element_of_a_completed_input_after_an_eager_completion() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let last = b.add(GraphSourceProbe::<i32>::new("last", log.clone()));
  let empty = b.add(GraphSourceProbe::<i32>::new("empty", log.clone()));
  let merge = b.add(Merge::<i32>::new(2, true).unwrap());
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(last, merge.in_port(0)).unwrap();
  b.connect(empty, merge.in_port(1)).unwrap();
  b.connect(merge.outlet(), probe).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  kit.step_all();
  kit.clear_events();

  // The push of `last` is delivered first, then the end of `empty`, then the end of `last`.
  let out = OutletId::new(0);
  kit
    .interpreter_mut()
    .with_stage_context(last.stage(), |cx| {
      cx.push(out, 1_i32).unwrap();
      cx.complete(out);
    })
    .unwrap();
  kit.interpreter_mut().with_stage_context(empty.stage(), |cx| cx.complete(out)).unwrap();
  kit.step_all();
  assert!(kit.last_events().is_empty());

  kit.request_downstream(probe.stage(), LIMIT);
  assert_eq!(
    *kit.last_events(),
    vec![InterpreterTestEvent::OnNext("probe".into(), "1".into()), InterpreterTestEvent::OnComplete("probe".into())]
  );
}
