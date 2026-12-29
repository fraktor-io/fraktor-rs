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

//! Port of `stream-tests/.../scaladsl/FlowIntersperseSpec.scala`.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::{GraphFlow, GraphFragment},
  operators::{basic_sources_sinks::SinkValue, windowing::IntersperseStage, AccumulateStage, FlowStage},
  shape::{FlowShape, Inlet, Outlet},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSink, TestSubscriber};

use super::{
  stage_blueprint::{await_result, head, StageBlueprint},
  stream_system::StreamSystem,
};

const SECOND: Duration = Duration::from_secs(1);

type Text = Flow<String, String, NotUsed>;

/// `initial-input-buffer-size = 2` (`FlowIntersperseSpec.scala:23-25`).
fn start() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

fn intersperse_stage(start: Option<&str>, inject: &str, end: Option<&str>) -> Text {
  let stage = IntersperseStage::new(start.map(String::from), String::from(inject), end.map(String::from));
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, cx| stage.create_logic_and_materialized_value(ins[0], outs[0], cx),
  )))
}

/// `Flow[String].intersperse(inject)`.
fn intersperse(inject: &str) -> Text {
  intersperse_stage(None, inject, None)
}

/// `Flow[String].intersperse("[", ",", "]")`.
fn surround() -> Text {
  intersperse_stage(Some("["), ",", Some("]"))
}

/// `Source(elements).map(_.toString)`.
fn texts(elements: &[i32]) -> Source<String> {
  Source::from_vec(elements.to_vec()).via(Flow::from_function(|element: i32| element.to_string()))
}

/// `source.runWith(TestSink())`.
fn probe_of(source: &Source<String>, mat: &StreamSystem) -> Arc<TestSubscriber<String>> {
  source.run_with(&TestSink::probe(), mat).expect("the stream runs")
}

/// `TestSource[String]().intersperse(",").toMat(TestSink[String]())(Keep.both).run()`.
fn between_probes(mat: &StreamSystem) -> (Arc<TestPublisher<String>>, Arc<TestSubscriber<String>>) {
  let p1 = TestPublisher::probe();
  let p2 = probe_of(&Source::from_publisher(p1.clone()).via(intersperse(",")), mat);
  (p1, p2)
}

/// `FlowIntersperseSpec.scala:28-33`.
#[test]
fn inject_element_between_existing_elements() {
  let mat = start();
  let probe = probe_of(&texts(&[1, 2, 3]).via(intersperse(",")), &mat);
  probe.expect_subscription();
  assert_eq!(probe.to_strict(SECOND).concat(), "1,2,3");
}

/// `FlowIntersperseSpec.scala:35-39`.
#[test]
fn inject_element_between_existing_elements_when_downstream_is_fold() {
  let mat = start();
  let fold = AccumulateStage::fold(String::new(), |all: &mut String, element: String| all.push_str(&element));
  let fold_sink: Sink<String, SinkValue<String>> =
    Flow::from_graph(GraphFlow::from_flow_stage(fold)).to_mat(head(), Keep::right).named("foldSink");
  let concated = texts(&[1, 2, 3]).via(intersperse(",")).run_with(&fold_sink, &mat).expect("the stream runs");
  assert_eq!(await_result(&concated), "1,2,3");
}

/// `FlowIntersperseSpec.scala:41-45`.
#[test]
fn inject_element_between_existing_elements_and_surround_with_brackets() {
  let mat = start();
  let probe = probe_of(&texts(&[1, 2, 3]).via(surround()), &mat);
  assert_eq!(probe.to_strict(SECOND).concat(), "[1,2,3]");
}

/// `FlowIntersperseSpec.scala:47-51`.
#[test]
fn demonstrate_how_to_prepend_only() {
  let mat = start();
  let prepended = texts(&[1, 2, 3]).via(intersperse(",")).via(Flow::prepend(Source::single(String::from(">> "))));
  let probe = probe_of(&prepended, &mat);
  assert_eq!(probe.to_strict(SECOND).concat(), ">> 1,2,3");
}

/// `FlowIntersperseSpec.scala:53-58`.
#[test]
fn surround_empty_stream_with_brackets() {
  let mat = start();
  let probe = probe_of(&texts(&[]).via(surround()), &mat);
  probe.expect_subscription();
  assert_eq!(probe.to_strict(SECOND).concat(), "[]");
}

/// `FlowIntersperseSpec.scala:60-65`.
#[test]
fn surround_single_element_stream_with_brackets() {
  let mat = start();
  let probe = probe_of(&texts(&[1]).via(surround()), &mat);
  probe.expect_subscription();
  assert_eq!(probe.to_strict(SECOND).concat(), "[1]");
}

/// `FlowIntersperseSpec.scala:67-72`.
#[test]
fn complete_the_stage_when_the_source_has_been_completed() {
  let mat = start();
  let (p1, p2) = between_probes(&mat);
  p2.request(10);
  p1.send_next(String::from("a"));
  p1.send_next(String::from("b"));
  p1.send_complete();
  p2.expect_next(String::from("a")).expect_next(String::from(",")).expect_next(String::from("b")).expect_complete();
}

/// `FlowIntersperseSpec.scala:74-80`.
#[test]
fn complete_the_stage_when_the_sink_has_been_cancelled() {
  let mat = start();
  let (p1, p2) = between_probes(&mat);
  p2.request(10);
  p1.send_next(String::from("a"));
  p1.send_next(String::from("b"));
  p2.expect_next(String::from("a")).expect_next(String::from(",")).cancel();
  while p1.expect_event() != PublisherEvent::CancelSubscription {}
}
