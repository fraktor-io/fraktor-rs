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

//! The stages that `concat_all_lazy` runs for one appended source (`internalConcat`, `Flow.scala:3721-3763`).
//!
//! `FlowConcatSpec.scala` looks for them in the text of the traversal builder. Here they are the stages of
//! the materialized graph.

extern crate fraktor_actor;

use alloc::{string::String, vec, vec::Vec};

use super::{Flow, Sink, Source};
use crate::kernel::{
  attributes::Attributes,
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment},
  interpreter::GraphInterpreter,
  operators::{basic_sources_sinks::SinkValue, lazy_future_unfold::LazySource, MapStage},
  stage::MaterializationEnv,
  traversal::{Keep, NotUsed},
};

const LIMIT: usize = 1000;

/// Materializes `source` in front of `Sink.seq`, without running it.
fn materialized(source: Source<i32>) -> (GraphInterpreter, SinkValue<Vec<i32>>) {
  let graph = source.to_mat(Sink::seq(), Keep::right).closed().expect("a closed graph");
  graph.materialize(&MaterializationEnv::empty()).expect("a materialized graph")
}

/// The stages in front of the sink, in the order in which they were materialized.
fn stages(source: Source<i32>) -> Vec<String> {
  stages_of(&source.to(Sink::seq()))
}

fn stages_of(graph: &RunnableGraph<NotUsed>) -> Vec<String> {
  let graph = graph.closed().expect("a closed graph");
  let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("a materialized graph");
  let labels = (0..graph.stage_count()).map(|stage| String::from(interpreter.stage(stage).label()));
  labels.filter(|label| label != "seqSink").collect()
}

fn run(source: Source<i32>) -> Result<Vec<i32>, StreamError> {
  let (mut graph, elements) = materialized(source);
  graph.init();
  graph.execute(LIMIT);
  elements.value().expect("the stream is over")
}

fn after_one(that: Source<i32>) -> Source<i32> {
  Source::single(1).concat_all_lazy([that])
}

/// `Source(List(...))` with one element is `Source.single` (`Source.scala:441`).
#[test]
fn a_single_element_is_appended_by_single_concat() {
  for that in [Source::single(2), Source::from_vec(vec![2])] {
    assert_eq!(stages(after_one(that.clone())), ["singleSource", "SingleConcat"]);
    assert_eq!(run(after_one(that)).expect("elements"), [1, 2]);
  }
}

#[test]
fn an_iterable_is_appended_by_iterable_concat() {
  let concat = after_one(Source::from_vec(vec![2, 3, 4]));
  assert_eq!(stages(concat.clone()), ["singleSource", "IterableConcat"]);
  assert_eq!(run(concat).expect("elements"), [1, 2, 3, 4]);
}

#[test]
fn a_failed_source_is_appended_by_failed_concat() {
  let failure = StreamError::from_message("boom");
  let concat = after_one(Source::failed(failure.clone()));
  assert_eq!(stages(concat.clone()), ["singleSource", "FailedConcat"]);
  assert!(run(concat).expect_err("a failure").same_instance(&failure));
}

/// `FlowConcatSpec.scala`, "fail eagerly when concat with a failed source even if upstream never finishes".
#[test]
fn a_failed_source_does_not_wait_for_an_upstream_that_never_finishes() {
  let failure = StreamError::from_message("failed-source-eager");
  let concat = Source::never().concat_all_lazy([Source::failed(failure.clone())]);
  assert!(run(concat).expect_err("a failure").same_instance(&failure));
}

/// `internalConcat` gives back the stream itself (`Flow.scala:3723`).
#[test]
fn the_empty_source_adds_no_stage() {
  for that in [Source::empty(), Source::from_vec(Vec::new())] {
    assert_eq!(stages(after_one(that)), ["singleSource"]);
  }
}

/// The attributes of a source do not hide its stage (`TraversalBuilder.scala:414-420`).
#[test]
fn a_source_with_attributes_of_its_own_is_still_found() {
  let made: [(&str, Source<i32>); 4] = [
    ("withAttributes", Source::single(2).with_attributes(Attributes::none())),
    ("addAttributes", Source::single(2).add_attributes(Attributes::name("two"))),
    ("named", Source::single(2).named("two")),
    ("fromGraph", Source::from_graph(Source::single(2).graph().clone())),
  ];
  for (name, that) in made {
    assert_eq!(stages(after_one(that)), ["singleSource", "SingleConcat"], "{name}");
  }
}

/// `TraversalBuilder.getValuePresentedSource` finds nothing in the last ones, and `internalConcat` has no
/// stage for an `EmptySource` that is not `Source.empty` itself (`Flow.scala:3759`).
#[test]
fn every_other_source_runs_in_front_of_a_junction() {
  let failure = StreamError::from_message("boom");
  let imported = GraphFragment::new(|builder: &mut GraphDsl| Source::single(2).graph().add_to(builder));
  let made: [(&str, Source<i32>); 7] = [
    ("an empty source with a name", Source::empty().named("empty")),
    ("mapMaterializedValue", Source::single(2).map_materialized_value(|_| NotUsed)),
    ("via", Source::single(2).via_stage(MapStage::new(|element: i32| element))),
    ("a graph around it", Source::from_graph(imported)),
    ("elements and a failure", Source::from_vec_then_fail(vec![2, 3], failure)),
    ("never", Source::never()),
    (
      "lazySource",
      Source::from_stage("lazySource", LazySource::new(|| Ok(Source::single(2)))).map_materialized_value(|_| NotUsed),
    ),
  ];
  for (name, that) in made {
    let stages = stages(after_one(that));
    assert!(stages.iter().any(|stage| stage == "Concat"), "{name}: {stages:?}");
    assert!(!stages.iter().any(|stage| stage == "SingleConcat"), "{name}: {stages:?}");
  }
}

/// A source in an island of its own stays there (`TraversalBuilder.scala:419`).
#[test]
fn a_source_with_an_island_of_its_own_runs_there() {
  for that in [Source::single(2).async_boundary(), Source::single(2).add_attributes(Attributes::dispatcher("other"))] {
    let graph = after_one(that).to(Sink::seq()).closed().expect("a closed graph");
    assert_eq!((graph.stage_count(), graph.island_count()), (4, 2), "both sources, the junction and the sink");
  }
}

/// Only the case of one source goes through `internalConcat` (`Flow.scala:3768-3781`).
#[test]
fn two_sources_run_in_front_of_a_junction() {
  let concat = Source::single(1).concat_all_lazy([Source::single(2), Source::single(3)]);
  assert_eq!(stages(concat.clone()).iter().filter(|stage| *stage == "singleSource").count(), 3);
  assert_eq!(run(concat).expect("elements"), [1, 2, 3]);
}

#[test]
fn a_flow_and_an_outlet_append_a_source_as_a_source_does() {
  let same = Flow::from_function(|element: i32| element);
  let flow = Source::single(1).via(same.concat_all_lazy([Source::single(2)]));
  assert!(stages(flow.clone()).iter().any(|stage| stage == "SingleConcat"), "{:?}", stages(flow));

  let outlet = RunnableGraph::from_parts(|builder| {
    let (outlet, mat) = Source::single(1).graph().add_to(builder)?;
    let (inlet, elements) = Sink::seq().graph().add_to(builder)?;
    builder.discard(elements)?;
    builder.from(outlet).concat_all_lazy([Source::single(2)])?.to(inlet)?;
    Ok(mat)
  });
  assert!(stages_of(&outlet).iter().any(|stage| stage == "SingleConcat"), "{:?}", stages_of(&outlet));
}

/// The blueprint gives the appended elements to each run.
#[test]
fn a_stream_with_an_appended_source_runs_more_than_once() {
  for (that, elements) in [(Source::single(2), vec![1, 2]), (Source::from_vec(vec![2, 3]), vec![1, 2, 3])] {
    let concat = after_one(that);
    for _ in 0..2 {
      assert_eq!(run(concat.clone()).expect("elements"), elements);
    }
  }
}
