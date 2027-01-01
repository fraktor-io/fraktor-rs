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

//! Port of `stream-tests/.../impl/fusing/InterpreterStressSpec.scala` (#1886).
//!
//! The operators are the production ones, and the chains of the ported cases are as long as in the original. The chain
//! of maps is a `LongRunningTest` there too: here it takes about 40 seconds and 1.2 GB without optimization.
//!
//! Two of the 5 cases are open. `InterpreterStressSpec.scala:83` and `:97` expect
//! `Cancel(SubscriptionWithCancelException.StageWasCompleted)` (`GraphStage.scala:925-926`), but `complete_stage`
//! cancels with `None`, which also stands for `NoMoreElementsNeeded`. The two tests whose names end in
//! `without_the_cancel_cause` check the other events of these cases.

extern crate fraktor_actor;

use std::{
  fmt::Debug,
  iter::{once, repeat_n},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::Flow,
  graph_ops::GraphDsl,
  operators::{BatchStage, FlowStage, MapStage},
  stage::{CreateContext, MaterializationEnv, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent,
};

const CHAIN_LENGTH: usize = 1000 * 1000;
const REPETITION: i32 = 100;

/// An element of `FlowWithContext`, the only flow with `take` and `drop`, with an empty context.
type Element = (i32, ());

fn request_one() -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne("upstream".into())
}

fn on_next(element: impl Debug) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext("downstream".into(), format!("{element:?}"))
}

fn on_complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete("downstream".into())
}

/// `Cancel(_)`. `None` does not tell the cause (see the top of this file).
fn cancel() -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel("upstream".into(), None)
}

/// `OneBoundedSetup` (`GraphInterpreterSpecKit.scala:585-688`).
struct OneBounded {
  kit: GraphInterpreterSpecKit,
  upstream: usize,
  downstream: usize,
}

impl OneBounded {
  /// A chain whose stages are created one by one from their connections.
  fn new(chain: Vec<StageLogic>) -> Self {
    let downstream = chain.len() + 1;
    let kit = GraphInterpreterSpecKit::one_bounded::<i32>(chain);
    Self { kit, upstream: 0, downstream }.prefetched()
  }

  /// A chain of the given operators.
  fn wired<'a>(operators: impl IntoIterator<Item = &'a Flow<Element, Element, NotUsed>>) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut graph = GraphDsl::new();
    let upstream = graph.add(GraphSourceProbe::<Element>::new("upstream", events.clone()));
    let mut outlet = upstream;
    for operator in operators {
      let (flow, _) = operator.graph().add_to(&mut graph).expect("the operator is added");
      graph.connect(outlet, flow.inlet()).expect("the ports are free");
      outlet = flow.outlet();
    }
    let downstream = graph.add(GraphSinkProbe::<Element>::new("downstream", events.clone()));
    graph.connect(outlet, downstream).expect("the ports are free");
    let closed = graph.build_closed().expect("a closed graph");
    let (interpreter, _) = closed.materialize(&MaterializationEnv::empty()).expect("the stages are created");
    let kit = GraphInterpreterSpecKit::from_interpreter(interpreter, events);
    Self { kit, upstream: upstream.stage(), downstream: downstream.stage() }.prefetched()
  }

  /// Detached stages need the prefetch.
  fn prefetched(mut self) -> Self {
    self.kit.interpreter_mut().execute(usize::MAX);
    self
  }

  fn on_next<T: Send + 'static>(&mut self, element: T) {
    self.kit.push_upstream(self.upstream, element, usize::MAX);
  }

  fn request_one(&mut self) {
    self.kit.request_downstream(self.downstream, usize::MAX);
  }

  /// `lastEvents() should be(Set(expected))`, which also rejects an event that came twice.
  #[track_caller]
  fn expect_events(&mut self, expected: &[InterpreterTestEvent]) {
    let events = self.kit.last_events();
    let same = events.len() == expected.len() && expected.iter().all(|event| events.contains(event));
    assert!(same, "expected {expected:?} in any order, got {events:?}");
  }
}

/// `Vector.fill(length)(operator)`, whose first stage reads connection `first`.
fn fill(operator: &impl FlowStage<Mat = NotUsed>, first: usize, length: usize) -> Vec<StageLogic> {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let context = CreateContext::new(&attributes, &env);
  let stage = |id| operator.create_logic_and_materialized_value(id, id + 1, &context).expect("the stage is created").0;
  (first..first + length).map(stage).collect()
}

/// `Map((x: Int) => x + 1)`.
fn map() -> MapStage<i32, i32> {
  MapStage::new(|x| x + 1)
}

/// `InterpreterStressSpec.scala:37-58`.
#[test]
fn work_with_a_massive_chain_of_maps() {
  let mut s = OneBounded::new(fill(&map(), 0, CHAIN_LENGTH));
  s.expect_events(&[]);
  for i in 0..REPETITION {
    s.request_one();
    s.expect_events(&[request_one()]);
    s.on_next(i);
    s.expect_events(&[on_next(i + CHAIN_LENGTH as i32)]);
  }
  s.kit.complete_upstream(s.upstream, usize::MAX);
  s.expect_events(&[on_complete()]);
}

/// `InterpreterStressSpec.scala:60-88` with 1000 maps instead of a million.
#[test]
fn work_with_a_chain_of_maps_with_early_complete_without_the_cancel_cause() {
  let half_length = 500;
  let mapped = FlowWithContext::<Element, i32, ()>::identity().map(|x| x + 1).as_flow();
  let take_half = FlowWithContext::<Element, i32, ()>::identity().take(REPETITION as usize / 2).as_flow();
  let maps = || repeat_n(&mapped, half_length);
  let mut s = OneBounded::wired(maps().chain(once(&take_half)).chain(maps()));
  s.expect_events(&[]);
  for i in 0..REPETITION / 2 - 1 {
    s.request_one();
    s.expect_events(&[request_one()]);
    s.on_next((i, ()));
    s.expect_events(&[on_next((i + 1000, ()))]);
  }
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next((0, ()));
  s.expect_events(&[cancel(), on_complete(), on_next((1000, ()))]);
}

/// `InterpreterStressSpec.scala:90-99`.
#[test]
fn work_with_a_massive_chain_of_takes_without_the_cancel_cause() {
  let take_one = FlowWithContext::<Element, i32, ()>::identity().take(1).as_flow();
  let mut s = OneBounded::wired(repeat_n(&take_one, CHAIN_LENGTH / 10));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next((0, ()));
  s.expect_events(&[cancel(), on_next((0, ())), on_complete()]);
}

/// `InterpreterStressSpec.scala:101-117`.
#[test]
fn work_with_a_massive_chain_of_drops() {
  let length = CHAIN_LENGTH / 1000;
  let drop_one = FlowWithContext::<Element, i32, ()>::identity().drop(1).as_flow();
  let mut s = OneBounded::wired(repeat_n(&drop_one, length));
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  for _ in 0..length {
    s.on_next((0, ()));
    s.expect_events(&[request_one()]);
  }
  s.on_next((0, ()));
  s.expect_events(&[on_next((0, ()))]);
}

/// `InterpreterStressSpec.scala:119-134`.
#[test]
fn work_with_a_massive_chain_of_batches_by_overflowing_to_the_heap() {
  let batch = BatchStage::weighted(0, |_: &i32| 0, |x: i32| x, |total: &mut i32, x| *total += x);
  let mut s = OneBounded::new(fill(&batch, 0, CHAIN_LENGTH / 10));
  s.expect_events(&[request_one()]);
  for _ in 0..REPETITION {
    s.on_next(1);
    s.expect_events(&[request_one()]);
  }
}
