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

//! Port of FlowOrElseSpec.scala (Pekko v2.0.0).

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{junction::OrElse, GraphDsl, GraphStage, StageRef},
  shape::Outlet,
  stage::{CancellationStrategy, MaterializationEnv},
};
use fraktor_stream_testkit::testkit::graph::harness::GraphTerminalSource;
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit,
  InterpreterTestEvent::{self, Cancel, OnComplete, OnError, OnNext, RequestOne},
};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSinkProbe, GraphSourceProbe, GraphVecSource};

const LIMIT: usize = 1000;

fn collect<A, B, T>(primary: A, secondary: B) -> Vec<T>
where
  A: GraphStage<Shape = Outlet<T>>,
  B: GraphStage<Shape = Outlet<T>>,
  T: Clone + Send + 'static,
{
  collect_blueprints(StageRef::new(primary), StageRef::new(secondary))
}

/// `primary.orElse(secondary).runWith(Sink.seq)` over blueprints the caller may keep using.
fn collect_blueprints<A, B, T>(primary: StageRef<A>, secondary: StageRef<B>) -> Vec<T>
where
  A: GraphStage<Shape = Outlet<T>>,
  B: GraphStage<Shape = Outlet<T>>,
  T: Clone + Send + 'static,
{
  let mut b = GraphDsl::new();
  let a = b.add::<A>(primary);
  let z = b.add::<B>(secondary);
  let stage = b.add(OrElse::new());
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::new());
  b.connect(a, stage.in_port(0)).unwrap();
  b.connect(z, stage.in_port(1)).unwrap();
  b.connect(stage.outlet(), sink).unwrap();
  let (mut graph, probe) = b.build(probe_mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(LIMIT);
  assert_eq!(probe.terminal(), Some(Ok(())));
  assert!(graph.is_completed());
  probe.elements()
}

struct ProbedOrElse {
  kit: GraphInterpreterSpecKit,
  input: [usize; 2],
  output: usize,
}

impl ProbedOrElse {
  fn new() -> Self {
    Self::with_cancellation_strategy(CancellationStrategy::default())
  }

  fn with_cancellation_strategy(strategy: CancellationStrategy) -> Self {
    let events = Default::default();
    let mut b = GraphDsl::new();
    let primary = b.add(GraphSourceProbe::<i32>::new("primary", Arc::clone(&events)));
    let secondary = b.add(GraphSourceProbe::new("secondary", events.clone()));
    let stage = b.add_with_attributes(OrElse::new(), Attributes::cancellation_strategy(strategy));
    let sink = b.add(GraphSinkProbe::new("out", events.clone()));
    b.connect(primary, stage.in_port(0)).unwrap();
    b.connect(secondary, stage.in_port(1)).unwrap();
    b.connect(stage.outlet(), sink).unwrap();
    let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    Self {
      kit: GraphInterpreterSpecKit::from_interpreter(interpreter, events),
      input: [primary.stage(), secondary.stage()],
      output: sink.stage(),
    }
  }

  fn request(&mut self) {
    self.kit.request_downstream(self.output, LIMIT);
  }

  fn push(&mut self, input: usize, value: i32) {
    self.kit.push_upstream(self.input[input], value, LIMIT);
  }

  fn complete(&mut self, input: usize) {
    self.kit.complete_upstream(self.input[input], LIMIT);
  }

  fn fail(&mut self, input: usize, error: StreamError) {
    self.kit.fail_upstream(self.input[input], error, LIMIT);
  }

  fn events(&mut self) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    self.kit.last_events()
  }
}

#[test]
fn pass_elements_from_the_first_input() {
  assert_eq!(collect(GraphVecSource::new([1, 2, 3]), GraphVecSource::new([4, 5, 6])), [1, 2, 3]);
}

#[test]
fn pass_elements_from_the_second_input_if_the_first_is_empty() {
  assert_eq!(collect(GraphTerminalSource::completed(false), GraphVecSource::new([4, 5, 6])), [4, 5, 6]);
}

#[test]
fn pass_primary_through_and_cancel_secondary() {
  let mut s = ProbedOrElse::new();
  s.request();
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.push(0, 1);
  let events = s.events();
  assert!(events.contains(&OnNext("out".into(), "1".into())));
  assert!(events.contains(&Cancel("secondary".into(), None)));
  s.complete(0);
  assert_eq!(*s.events(), [OnComplete("out".into())]);
}

#[test]
fn completes_after_primary_emits_even_while_fallback_cancellation_is_pending() {
  let strategy = CancellationStrategy::after_delay(Duration::from_millis(500), CancellationStrategy::PropagateFailure);
  let mut s = ProbedOrElse::with_cancellation_strategy(strategy);
  s.request();
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.push(0, 1);
  assert_eq!(*s.events(), [OnNext("out".into(), "1".into())]);
  s.request();
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.complete(0);
  assert_eq!(*s.events(), [OnComplete("out".into())]);
  let [(stage, inlet)] = s.kit.interpreter().pending_cancellation_timers().try_into().unwrap();
  assert!(s.kit.interpreter_mut().fire_cancellation_timer(stage, inlet));
  s.kit.step_all();
  assert_eq!(*s.events(), [Cancel("secondary".into(), None)]);
}

#[test]
fn switch_pending_demand_to_secondary_after_empty_primary() {
  let mut s = ProbedOrElse::new();
  s.request();
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.complete(0);
  assert_eq!(*s.events(), [RequestOne("secondary".into())]);
  s.push(1, 4);
  assert_eq!(*s.events(), [OnNext("out".into(), "4".into())]);
  s.complete(1);
  assert_eq!(*s.events(), [OnComplete("out".into())]);
}

#[test]
fn pass_secondary_when_primary_is_lazy_empty() {
  assert_eq!(collect(GraphTerminalSource::completed(true), GraphVecSource::new([4])), [4]);
}

#[test]
fn pass_all_requested_elements_from_secondary() {
  let mut s = ProbedOrElse::new();
  s.request();
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.complete(0);
  for value in 1..=3 {
    assert_eq!(*s.events(), [RequestOne("secondary".into())]);
    s.push(1, value);
    assert_eq!(*s.events(), [OnNext("out".into(), value.to_string())]);
    s.request();
  }
  s.complete(1);
  assert!(s.events().contains(&OnComplete("out".into())));
}

#[test]
fn complete_when_both_inputs_complete_without_elements() {
  let mut s = ProbedOrElse::new();
  s.complete(0);
  assert!(s.events().is_empty());
  s.complete(1);
  assert_eq!(*s.events(), [OnComplete("out".into())]);
}

#[test]
fn complete_when_secondary_then_primary_complete_without_elements() {
  let mut s = ProbedOrElse::new();
  s.complete(1);
  assert!(s.events().is_empty());
  s.complete(0);
  assert_eq!(*s.events(), [OnComplete("out".into())]);
}

#[test]
fn continue_passing_primary_when_secondary_completes() {
  let mut s = ProbedOrElse::new();
  s.request();
  s.complete(1);
  assert_eq!(*s.events(), [RequestOne("primary".into())]);
  s.push(0, 1);
  s.complete(0);
  assert_eq!(*s.events(), [OnNext("out".into(), "1".into()), OnComplete("out".into())]);
}

fn fail_without_fallback(input: usize, cancelled: &str) {
  let mut s = ProbedOrElse::new();
  let error = StreamError::from_message("input failed");
  s.fail(input, error.clone());
  let events = s.events();
  assert!(events.contains(&OnError("out".into(), error.clone())));
  assert!(events.contains(&Cancel(cancelled.into(), Some(error))));
}

#[test]
fn fail_when_primary_fails() {
  fail_without_fallback(0, "secondary");
}

#[test]
fn fail_when_secondary_fails() {
  fail_without_fallback(1, "primary");
}

#[test]
fn work_in_the_example() {
  let source1 = StageRef::new(GraphVecSource::new(["First source"]));
  let source2 = StageRef::new(GraphVecSource::new(["Second source"]));
  let empty_source = StageRef::new(GraphTerminalSource::completed(false));

  assert_eq!(collect_blueprints(source1, source2.clone()), ["First source"]);
  assert_eq!(collect_blueprints(empty_source, source2), ["Second source"]);
}
