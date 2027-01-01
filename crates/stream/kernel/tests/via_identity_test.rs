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

//! `Flow[T]` beside another operator adds no stage (`Source.scala:70-88`, `Flow.scala:85-115` and
//! `Flow.scala:157-164`). `FlowSpec.scala:321-343` has the cases of `Flow`.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  graph_ops::{GraphDsl, GraphFlow, GraphFragment},
  shape::Shape,
  traversal::{Keep, NotUsed, TraversalBuilder},
};

fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::identity())
}

fn add_one() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|n| n + 1)
}

fn stages<S: Shape, M: Send + 'static>(graph: &GraphFragment<S, M>) -> usize {
  let mut builder = GraphDsl::new();
  let (_, mat) = graph.add_to(&mut builder).expect("a graph that is composed correctly");
  builder.discard(mat).expect("the value of this builder");
  builder.stage_count()
}

fn is_empty<M>(source: &Source<i32, M>) -> bool
where
  M: Send + 'static,
{
  TraversalBuilder::is_empty_source(source.graph())
}

/// `FlowSpec.scala:321-325`
#[test]
fn eliminate_passed_in_when_matval_from_passed_in_not_used() {
  let map = add_one();
  assert!(map.clone().via_mat(identity(), Keep::left).graph() == map.graph());
  assert!(map.clone().via(identity()).graph() == map.graph());
}

/// `FlowSpec.scala:327-331`
#[test]
fn not_eliminate_passed_in_when_matval_from_passed_in_is_used() {
  let map = add_one();
  let result = map.clone().via_mat(identity(), Keep::right);
  assert!(result.graph() != map.graph());
  assert_eq!(stages(result.graph()), 1);
}

/// `FlowSpec.scala:333-337`
#[test]
fn eliminate_itself_if_identity() {
  let map = add_one();
  assert!(identity().via_mat(map.clone(), Keep::right).graph() == map.graph());
}

/// `FlowSpec.scala:339-343`
#[test]
fn not_eliminate_itself_if_identity_but_matval_is_used() {
  let map = add_one();
  let result = identity().via_mat(map.clone(), Keep::left);
  assert!(result.graph() != map.graph());
  assert_eq!(stages(result.graph()), 1);
}

/// `GraphFlow` is the graph of a `Flow`, and its `via` leaves the identity out as well.
#[test]
fn the_graph_of_a_flow_leaves_the_identity_out() {
  let map = add_one();
  assert!(map.graph().clone().via(GraphFlow::identity()) == *map.graph());
}

/// `Source.scala:72-75`: the source itself comes back, so `Source.empty` stays the empty source.
#[test]
fn a_source_via_the_identity_is_the_source_itself() {
  let source = Source::from_vec(vec![1, 2]).with_attributes(Attributes::name("numbers"));
  let via = source.clone().via(identity());
  assert!(via.graph() == source.graph());
  assert_eq!(via.attributes().get::<NameAttribute>(), source.attributes().get::<NameAttribute>());
  assert!(is_empty(&Source::empty().via(identity())));
  assert!(is_empty(&Source::empty().via_mat(identity(), Keep::left)));
}

/// `Source.scala:76-80`: the source is another one, without a stage more, and it keeps its attributes
/// (`append` copies the builder of the source, `TraversalBuilder.scala:960-961`).
#[test]
fn a_source_that_drops_its_value_reuses_its_stages() {
  let source = Source::<i32>::empty().map_materialized_value(|NotUsed| 7).named("numbers");
  for via in [source.clone().via_mat(identity(), Keep::right), source.clone().via_mat(identity(), Keep::none)] {
    assert_eq!(stages(via.graph()), 1);
    assert_eq!(via.attributes().get::<NameAttribute>(), source.attributes().get::<NameAttribute>());
  }
  for via in [Source::empty().via_mat(identity(), Keep::right), Source::empty().via_mat(identity(), Keep::none)] {
    assert!(!is_empty(&via), "another source than `Source.empty`");
  }
}

/// `Source.scala:81-84`: unlike a flow, a source wires the identity in for every other function.
#[test]
fn a_source_wires_the_identity_in_for_another_combiner() {
  let source = Source::<i32>::empty();
  assert_eq!(stages(source.clone().via_mat(identity(), Keep::both).graph()), 2);
  assert_eq!(stages(source.via_mat(identity(), |_, _| 7).graph()), 2);
  assert_eq!(stages(add_one().via_mat(identity(), Keep::both).graph()), 1);
  assert_eq!(stages(identity().via_mat(add_one(), Keep::both).graph()), 1);
}

/// Pekko compares the builder by reference (`Source.scala:72`, `Flow.scala:81`), so attributes, an island
/// or another value make a flow that is wired in, also when they change nothing.
#[test]
fn a_flow_made_from_the_identity_is_wired_in() {
  let made = [
    ("attributes", identity().with_attributes(Attributes::none())),
    ("a name", identity().named("identity")),
    ("an island", identity().async_boundary()),
    ("a materialized value", identity().map_materialized_value(|_| NotUsed)),
    ("via", identity().via(identity())),
    ("a function", Flow::from_function(|element| element)),
  ];
  for (name, flow) in made {
    let source = Source::empty().via(flow.clone());
    assert!(!is_empty(&source), "{name}");
    assert_eq!(stages(source.graph()), 2, "{name}");
    assert_eq!(stages(add_one().via(flow.clone()).graph()), 2, "{name}");
    assert_eq!(stages(flow.to_mat(Sink::ignore(), Keep::right).graph()), 2, "{name}");
  }
}

/// `Flow.scala:85-97`: the operator behind the identity keeps its attributes.
#[test]
fn a_flow_behind_the_identity_keeps_its_attributes() {
  let flow = identity().via(add_one().named("addOne"));
  assert_eq!(flow.attributes().get::<NameAttribute>(), Some(&NameAttribute::new("addOne")));
}

/// `Flow.scala:157-160`
#[test]
fn a_sink_behind_the_identity_needs_no_stage() {
  let sink = Sink::<i32, _>::ignore();
  assert!(identity().to_mat(sink.clone(), Keep::right).graph() == sink.graph());
  assert_eq!(stages(identity().to_mat(sink.clone(), Keep::left).graph()), 1);
  assert_eq!(stages(identity().to_mat(sink, |_, _| 7).graph()), 1);
}
