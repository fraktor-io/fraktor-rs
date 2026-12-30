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

//! The operators that `~>` appends to a port (`Graph.scala:1930-1960`, `PortOps`).

extern crate fraktor_actor;

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  graph_ops::{GraphDsl, PortOps},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::GraphSeqSink;

#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("TEST")
  }
}

impl Error for TestError {}

/// Runs `Source(1 to 3) ~> append ~> Sink.seq` and returns what the sink got.
fn run(append: impl FnOnce(PortOps<'_, i32>) -> PortOps<'_, i32>) -> (Vec<i32>, Option<Result<(), String>>) {
  let mut b = GraphDsl::new();
  let (outlet, mat) = Source::from_vec(vec![1, 2, 3]).graph().add_to(&mut b).unwrap();
  b.discard(mat).unwrap();
  let (inlet, observed) = b.add_mat(GraphSeqSink::new());
  append(b.from(outlet)).to(inlet).unwrap();
  let (mut graph, observed) = b.build(observed).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(1000);
  assert!(graph.is_completed());
  (observed.elements(), observed.terminal())
}

/// Asserts that the stream passes `elements` and then fails with the message `failure`.
fn assert_fails(append: impl FnOnce(PortOps<'_, i32>) -> PortOps<'_, i32>, elements: &[i32], failure: &str) {
  assert_eq!(run(append), (elements.to_vec(), Some(Err(failure.to_owned()))));
}

#[test]
fn map_concat_expands_the_elements_of_a_port() {
  let (elements, terminal) = run(|port| port.map_concat(|x| vec![x; x as usize]).unwrap());
  assert_eq!(elements, [1, 2, 2, 3, 3, 3]);
  assert_eq!(terminal, Some(Ok(())));
}

#[test]
fn try_map_concat_fails_with_the_error_of_the_iterator() {
  assert_fails(|port| port.try_map_concat(|x| Ok([Ok(x), Err(TestError)])).unwrap(), &[1], "TEST");
}

#[test]
fn limit_passes_the_elements_within_the_limit() {
  let (elements, terminal) = run(|port| port.limit(3).unwrap());
  assert_eq!(elements, [1, 2, 3]);
  assert_eq!(terminal, Some(Ok(())));
  assert_fails(|port| port.limit(2).unwrap(), &[1, 2], "limit of 2 reached");
}

#[test]
fn limit_weighted_adds_up_the_costs() {
  assert_fails(|port| port.limit_weighted(5, |x| i64::from(*x)).unwrap(), &[1, 2], "limit of 5 reached");
}

#[test]
fn try_limit_weighted_fails_with_the_error_of_the_cost_function() {
  assert_fails(
    |port| port.try_limit_weighted(5, |x| if *x == 2 { Err(TestError) } else { Ok(0) }).unwrap(),
    &[1],
    "TEST",
  );
}
