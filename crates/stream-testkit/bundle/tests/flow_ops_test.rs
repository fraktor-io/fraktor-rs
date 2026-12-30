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

//! What the ports of the Pekko specs leave out about `collect`, `collect_type`, `drop`, `take`, `zip_with_index` and
//! `Sink::collection`: that a blueprint starts anew in each run, that `Flow` and the ports of a graph have the
//! operators too, and `try_collect`.

extern crate fraktor_actor;

use std::{any::Any, collections::HashSet, error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  operators::basic_sources_sinks::SinkValue,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

use super::{
  flow_collect_type_spec::{fruit, seq_of, Apple, Fruit, Orange},
  stage_blueprint::{await_result, await_some},
  stream_system::StreamSystem,
};

#[derive(Debug, PartialEq, Eq)]
struct Odd(i32);

impl fmt::Display for Odd {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{} is odd", self.0)
  }
}

impl Error for Odd {}

/// Is not defined for 0, and fails for an odd number.
fn half(x: i32) -> Result<Option<i32>, Odd> {
  match x {
    | 0 => Ok(None),
    | x if x % 2 == 0 => Ok(Some(x / 2)),
    | x => Err(Odd(x)),
  }
}

fn one_to(last: i32) -> Source<i32, NotUsed> {
  Source::from_vec((1..=last).collect())
}

fn assert_fails_with_odd(value: &SinkValue<Vec<i32>>, odd: i32) {
  let error: StreamError = await_some("the failed value", || value.value()).expect_err("the stream fails");
  assert_eq!(error.downcast_ref::<Odd>(), Some(&Odd(odd)));
}

#[test]
fn each_run_of_a_blueprint_counts_anew() {
  let mat = StreamSystem::start();
  let flow = Flow::from_function(|x: i32| x).drop(1).take(2).zip_with_index();
  for _ in 0..2 {
    let pairs = one_to(5).via(flow.clone()).run_with(&Sink::seq(), &mat).expect("the stream runs");
    assert_eq!(await_result(&pairs), [(2, 0), (3, 1)]);
  }
}

#[test]
fn the_error_of_try_collect_fails_the_stream_by_default() {
  let mat = StreamSystem::start();
  let numbers = Source::from_vec(vec![0, 2, 3, 4]);
  let of_source = numbers.clone().try_collect(half).run_with(&Sink::seq(), &mat).expect("the stream runs");
  assert_fails_with_odd(&of_source, 3);
  let flow = Flow::from_function(|x| x).try_collect(half);
  let of_flow = numbers.via(flow).run_with(&Sink::seq(), &mat).expect("the stream runs");
  assert_fails_with_odd(&of_flow, 3);
}

#[test]
fn the_decider_resumes_behind_an_error_of_try_collect() {
  let resuming = Attributes::supervision_strategy(SupervisionDecider::resuming());
  let halves = Source::from_vec(vec![0, 2, 3, 4])
    .try_collect(half)
    .with_attributes(resuming)
    .run_with(&Sink::seq(), &StreamSystem::start())
    .expect("the stream runs");
  assert_eq!(await_result(&halves), [1, 2]);
}

#[test]
fn the_ports_of_a_graph_have_the_operators() {
  let mut b = GraphDsl::new();
  let (outlet, value) = one_to(20).graph().add_to(&mut b).expect("the source joins the graph");
  b.discard(value).expect("the value belongs to the builder");
  let (inlet, result) = Sink::seq().graph().add_to(&mut b).expect("the sink joins the graph");
  b.from(outlet)
    .drop(1)
    .and_then(|port| port.take(8))
    .and_then(|port| port.collect(|x| (x % 2 == 0).then_some(x)))
    .and_then(|port| port.try_collect(half))
    .and_then(|port| port.to(inlet))
    .expect("the ports are free");
  let graph = RunnableGraph::from_graph(b.build(result).expect("a closed graph"));
  assert_eq!(await_result(&graph.run(&StreamSystem::start()).expect("the stream runs")), [1, 2, 3, 4]);
}

/// The builder is made with the logic of the stage, and it decides which elements stay (`Sinks.scala:243-252`).
#[test]
fn each_run_of_a_collection_sink_builds_its_own() {
  let mat = StreamSystem::start();
  let sink = Sink::<i32, SinkValue<HashSet<i32>>>::collection();
  for (elements, kept) in [(vec![1, 2, 1], HashSet::from([1, 2])), (vec![3, 3], HashSet::from([3]))] {
    let set = Source::from_vec(elements).run_with(&sink, &mat).expect("the stream runs");
    assert_eq!(await_result(&set), kept);
  }
}

/// `Any` is a supertype of every type, also of one that is a supertype itself.
#[test]
fn collect_type_of_any_takes_every_element() {
  let all = seq_of(fruit().collect_type::<Box<dyn Any + Send>>());
  let oranges: Vec<_> = all.iter().map(|element| element.is::<Orange>()).collect();
  assert_eq!(oranges, [true, false, false, true]);
}

#[test]
fn flows_and_the_ports_of_a_graph_collect_a_type() {
  let flow = Flow::from_function(|fruit: Box<dyn Fruit>| fruit).collect_type::<Apple>();
  assert_eq!(seq_of(fruit().via(flow)), [Apple, Apple]);

  let mut b = GraphDsl::new();
  let (outlet, value) = fruit().graph().add_to(&mut b).expect("the source joins the graph");
  b.discard(value).expect("the value belongs to the builder");
  let (inlet, result) = Sink::seq().graph().add_to(&mut b).expect("the sink joins the graph");
  b.from(outlet).collect_type::<Orange>().and_then(|port| port.to(inlet)).expect("the ports are free");
  let graph = RunnableGraph::from_graph(b.build(result).expect("a closed graph"));
  assert_eq!(await_result(&graph.run(&StreamSystem::start()).expect("the stream runs")), [Orange, Orange]);
}
