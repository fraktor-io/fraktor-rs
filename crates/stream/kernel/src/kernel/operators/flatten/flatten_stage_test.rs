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

//! Which inner sources `FlattenMerge` and `FlattenConcat` read without running them (`StreamOfStreams.scala:127-154`,
//! `FlattenConcat.scala:260-284`). The stage has no materializer here, so it fails as soon as it runs one.

use alloc::{boxed::Box, string::ToString, sync::Arc, vec, vec::Vec};
use core::{marker::PhantomData, num::NonZeroUsize};
use std::sync::Mutex;

use super::{FlattenInput, FlattenStage, PresentedInner};
use crate::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  graph_ops::GraphFragment,
  interpreter::{Connection, GraphInterpreter},
  operators::{value_presented::IterableSource, FlowStage, MapStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  substream::sink::SubSink,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct Outer;

impl OutHandler for Outer {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  elements: Vec<u32>,
  completed: bool,
  failure: Option<StreamError>,
}

struct Receiver(Arc<Mutex<Seen>>);

impl InHandler for Receiver {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    self.0.lock().expect("the receiver").elements.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("the receiver").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("the receiver").failure = Some(error);
    Ok(())
  }
}

/// A flattening stage between a main stream and a receiver that act only when a test tells them to.
struct Bench<S = Source<u32>> {
  graph: GraphInterpreter,
  seen: Arc<Mutex<Seen>>,
  sources: PhantomData<S>,
}

impl<S: FlattenInput<u32>> Bench<S> {
  fn new(ordered: bool, width: usize) -> Self {
    let width = NonZeroUsize::new(width).expect("a width");
    let stage: FlattenStage<u32, S> = if ordered { FlattenStage::concat(width) } else { FlattenStage::merge(width) };
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, _) =
      stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("the stage");
    let mut outer = StageLogic::new(vec![], vec![0]);
    outer.set_out_handler(0, Box::new(Outer));
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut receiver = StageLogic::new(vec![1], vec![]);
    receiver.set_in_handler(0, Box::new(Receiver(seen.clone())));
    let wires = [((0, 0), (1, 0)), ((1, 0), (2, 0))].map(|(from, to)| Connection::new(Some(from), Some(to)));
    let mut graph = GraphInterpreter::new(vec![outer, logic, receiver], wires.into());
    graph.init();
    Self { graph, seen, sources: PhantomData }
  }

  fn request(&mut self) {
    self.graph.with_stage_context(2, |cx| cx.pull(IN)).expect("the receiver").expect("a request");
    self.graph.execute(100);
  }

  /// Whether the stage wants another inner source.
  fn wants_source(&mut self) -> bool {
    self.graph.with_stage_context(0, |cx| cx.is_available_out(OUT)).expect("the main stream")
  }

  fn give(&mut self, source: S) {
    self.graph.with_stage_context(0, |cx| cx.push(OUT, source)).expect("the main stream").expect("a wanted source");
    self.graph.execute(100);
  }

  fn end(&mut self) {
    self.graph.with_stage_context(0, |cx| cx.complete(OUT)).expect("the main stream");
    self.graph.execute(100);
  }

  fn elements(&self) -> Vec<u32> {
    self.seen.lock().expect("the receiver").elements.clone()
  }

  fn completed(&self) -> bool {
    self.seen.lock().expect("the receiver").completed
  }

  fn failure(&self) -> Option<StreamError> {
    self.seen.lock().expect("the receiver").failure.clone()
  }
}

#[test]
fn a_value_presented_source_is_read_without_a_materializer() {
  for ordered in [true, false] {
    let mut bench = Bench::new(ordered, 2);
    bench.request();
    for source in [
      Source::empty().named("wrapped"),
      Source::single(1).named("wrapped"),
      Source::from_vec(vec![2, 3]).named("wrapped"),
      Source::empty(),
    ] {
      bench.give(source);
      assert_eq!(bench.failure().map(|error| error.to_string()), None, "ordered = {ordered}");
    }
    assert_eq!(bench.elements(), [1], "ordered = {ordered}");
    bench.request();
    bench.request();
    assert_eq!(bench.elements(), [1, 2, 3], "ordered = {ordered}");
    bench.end();
    assert!(bench.completed(), "ordered = {ordered}");
  }
}

/// An element that is emitted at once and is the last one takes no slot (`addSingleSource`,
/// `StreamOfStreams.scala:156-163`).
#[test]
fn a_source_that_emits_at_once_and_is_over_takes_no_slot() {
  for ordered in [true, false] {
    let mut bench = Bench::new(ordered, 1);
    bench.request();
    bench.give(Source::single(1));
    assert!(bench.wants_source(), "ordered = {ordered}: the single source is over");
    bench.give(Source::single(2));
    assert!(!bench.wants_source(), "ordered = {ordered}: the next one waits in the only slot");
    bench.request();
    assert_eq!(bench.elements(), [1, 2], "ordered = {ordered}");
    assert!(bench.wants_source(), "ordered = {ordered}");
  }
}

/// `FlattenMerge` puts a source behind the others after each of its elements (`pushOut`,
/// `StreamOfStreams.scala:88-105`), and `FlattenConcat` drains the first one.
#[test]
fn only_a_merge_rotates_its_value_presented_sources() {
  for (ordered, expected) in [(true, [1, 2, 3, 4, 5]), (false, [1, 2, 4, 3, 5])] {
    let mut bench = Bench::new(ordered, 2);
    bench.request();
    bench.give(Source::from_vec(vec![1, 2, 3]));
    bench.give(Source::from_vec(vec![4, 5]));
    bench.end();
    for _ in 0..4 {
      bench.request();
    }
    assert_eq!(bench.elements(), expected, "ordered = {ordered}");
    assert!(bench.completed(), "ordered = {ordered}");
  }
}

/// A merge fails at once. A concatenation lets the sources before the failed one go first
/// (`addCompletedFutureElem`, `StreamOfStreams.scala:205`, `FlattenConcat.scala:209-214`).
#[test]
fn only_a_merge_fails_before_its_earlier_sources_are_over() {
  for ordered in [true, false] {
    let cause = StreamError::from_message("boom");
    let mut bench = Bench::new(ordered, 3);
    bench.request();
    bench.give(Source::from_vec(vec![1, 2]));
    bench.give(Source::failed(cause.clone()).named("wrapped"));
    assert_eq!(bench.failure().is_some(), !ordered, "ordered = {ordered}");
    if ordered {
      bench.request();
      assert_eq!(bench.elements(), [1, 2]);
      assert!(bench.failure().is_none(), "the failure waits for a request");
      bench.request();
    }
    assert!(bench.failure().expect("the failure").same_instance(&cause), "ordered = {ordered}");
  }
}

#[test]
fn a_failed_source_with_nothing_before_it_fails_the_stage_at_once() {
  for ordered in [true, false] {
    let cause = StreamError::from_message("boom");
    let mut bench = Bench::new(ordered, 2);
    bench.request();
    bench.give(Source::failed(cause.clone()));
    assert!(bench.failure().expect("the failure").same_instance(&cause), "ordered = {ordered}");
  }
}

/// A concatenation queues elements before it knows whether there are any, and a merge never does
/// (`addSourceElements`, `FlattenConcat.scala:154-167`, `addInflightIteratorSource`, `StreamOfStreams.scala:179-180`).
#[test]
fn a_source_without_elements_waits_only_in_a_concatenation() {
  for ordered in [true, false] {
    let mut bench = Bench::new(ordered, 2);
    bench.request();
    bench.give(Source::from_vec(vec![1, 2]));
    bench.give(Source::from_graph(GraphFragment::from_stage(IterableSource::new(vec![]))));
    assert_eq!(bench.wants_source(), !ordered, "ordered = {ordered}");
    bench.end();
    bench.request();
    assert_eq!(bench.elements(), [1, 2], "ordered = {ordered}");
    assert_eq!(bench.completed(), !ordered, "ordered = {ordered}: the end of a waiting source needs a request");
    if ordered {
      bench.request();
      assert!(bench.completed());
    }
  }
}

/// An inner source whose iterator does not know its length.
struct OddFrom(u32);

impl FlattenInput<u32> for OddFrom {
  fn value_presented(&self) -> Option<PresentedInner<u32>> {
    let first = self.0;
    Some(PresentedInner::Elements(Box::new((first..first + 2).filter(|element| element % 2 == 1))))
  }

  fn run_into(self, _: SubSink<u32>, _: &StageContext<'_>, _: &Attributes) -> Result<(), StreamError> {
    Err(StreamError::from_message("the source is read"))
  }
}

/// Such a source keeps its slot behind its last element, and hands the request on that finds it over.
#[test]
fn an_iterator_that_turns_out_to_be_over_hands_the_request_on() {
  for ordered in [true, false] {
    let mut bench = Bench::new(ordered, 3);
    bench.request();
    for first in [1, 3, 5] {
      bench.give(OddFrom(first));
    }
    bench.end();
    for _ in 0..2 {
      bench.request();
    }
    assert_eq!(bench.elements(), [1, 3, 5], "ordered = {ordered}");
    bench.request();
    assert!(bench.completed(), "ordered = {ordered}");
  }
}

/// `attachAndMaterializeSource` (`StreamOfStreams.scala:214-231`, `FlattenConcat.scala:225-258`).
#[test]
fn any_other_source_is_run() {
  for ordered in [true, false] {
    let mut bench = Bench::new(ordered, 2);
    bench.request();
    bench.give(Source::single(1).via_stage(MapStage::new(|element: u32| element)));
    let error = bench.failure().expect("nothing runs the source");
    assert_eq!(
      error.to_string(),
      "a flattened source needs a materializer that runs its island",
      "ordered = {ordered}"
    );
  }
}
