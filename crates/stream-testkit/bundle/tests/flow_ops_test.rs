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

//! What the ports of the Pekko specs leave out about `collect`, `collect_first`, `collect_while`, `drop`, `take`,
//! `zip_with_index`, and `Sink::collection`: that a blueprint starts anew in each run, that `Flow` and the ports of a
//! graph have the operators too, and the forms whose function returns a `Result`.

extern crate fraktor_actor;

use std::{collections::HashSet, error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{GraphDsl, PortOps},
  operators::basic_sources_sinks::SinkValue,
  shape::Inlet,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

use super::{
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

/// What `try_collect_first` and `try_collect_while` make of `numbers` under `decider`, on a source and on a flow.
fn halves(numbers: Vec<i32>, decider: SupervisionDecider) -> [SinkValue<Vec<i32>>; 4] {
  let mat = StreamSystem::start();
  let source = Source::from_vec(numbers);
  let flow = || Flow::from_function(|x| x);
  [
    source.clone().try_collect_first(half),
    source.clone().try_collect_while(half),
    source.clone().via(flow().try_collect_first(half)),
    source.via(flow().try_collect_while(half)),
  ]
  .map(|halves| {
    let supervised = halves.with_attributes(Attributes::supervision_strategy(decider.clone()));
    supervised.run_with(&Sink::seq(), &mat).expect("the stream runs")
  })
}

#[test]
fn the_error_of_try_collect_first_and_try_collect_while_goes_to_the_decider() {
  for value in &halves(vec![3, 2, 4, 0, 6], SupervisionDecider::stopping()) {
    assert_fails_with_odd(value, 3);
  }
  let resumed = halves(vec![3, 2, 4, 0, 6], SupervisionDecider::resuming());
  assert_eq!(resumed.each_ref().map(await_result), [vec![1], vec![1, 2], vec![1], vec![1, 2]]);
}

/// Runs `Source(1 to 20)` behind the operators that `wire` puts between the two ports, in the graph language.
fn wired(wire: impl FnOnce(PortOps<'_, i32>, Inlet<i32>)) -> Vec<i32> {
  let mut b = GraphDsl::new();
  let (outlet, value) = one_to(20).graph().add_to(&mut b).expect("the source joins the graph");
  b.discard(value).expect("the value belongs to the builder");
  let (inlet, result) = Sink::seq().graph().add_to(&mut b).expect("the sink joins the graph");
  wire(b.from(outlet), inlet);
  let graph = RunnableGraph::from_graph(b.build(result).expect("a closed graph"));
  await_result(&graph.run(&StreamSystem::start()).expect("the stream runs"))
}

#[test]
fn the_ports_of_a_graph_end_with_the_first_answer_or_without_one() {
  let above_two = |x| (x > 2).then_some(x * 2);
  let below_four = |x| (x < 4).then_some(x * 2);
  assert_eq!(wired(|port, inlet| port.collect_first(above_two).unwrap().to(inlet).unwrap()), [6]);
  assert_eq!(wired(|port, inlet| port.collect_while(below_four).unwrap().to(inlet).unwrap()), [2, 4, 6]);
  assert_eq!(
    wired(|port, inlet| port.try_collect_first(move |x| Ok::<_, Odd>(above_two(x))).unwrap().to(inlet).unwrap()),
    [6]
  );
  assert_eq!(
    wired(|port, inlet| port.try_collect_while(move |x| Ok::<_, Odd>(below_four(x))).unwrap().to(inlet).unwrap()),
    [2, 4, 6]
  );
}

#[test]
fn the_ports_of_a_graph_have_the_operators() {
  let halves = wired(|port, inlet| {
    port
      .drop(1)
      .and_then(|port| port.take(8))
      .and_then(|port| port.collect(|x| (x % 2 == 0).then_some(x)))
      .and_then(|port| port.try_collect(half))
      .and_then(|port| port.to(inlet))
      .expect("the ports are free");
  });
  assert_eq!(halves, [1, 2, 3, 4]);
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
