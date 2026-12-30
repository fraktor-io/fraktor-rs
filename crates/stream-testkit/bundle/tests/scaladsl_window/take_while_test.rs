// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The forms of `takeWhile` that `FlowTakeWhileSpec` does not reach: on the outlet of a graph
//! (`Graph.scala:1930-1960`), and with a predicate that returns a `Result`.

extern crate fraktor_actor;

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{RunnableGraph, Source},
  graph_ops::{GraphDsl, PortOps},
  shape::Inlet,
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink, TestSubscriber};

use crate::{graph_partial_spec::add, stream_system::StreamSystem};

#[derive(Debug)]
struct Refused;

impl fmt::Display for Refused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("no answer")
  }
}

impl Error for Refused {}

fn with_probe(source: &Source<i32>, case: impl FnOnce(&TestSubscriber<i32>)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    case(&source.run_with(&TestSink::probe(), &mat).expect("the stream runs"));
  });
}

/// Runs `Source(1 to 5) ~> operator ~> TestSink()`, wired in the graph language, and then `case`.
fn wired(operator: impl Fn(PortOps<'_, i32>, Inlet<i32>), case: impl FnOnce(&TestSubscriber<i32>)) {
  let mut b = GraphDsl::new();
  let numbers = add(&mut b, Source::from_vec(vec![1, 2, 3, 4, 5]).graph());
  let (inlet, probe) = TestSink::probe().graph().add_to(&mut b).expect("a sink");
  operator(b.from(numbers), inlet);
  let graph = RunnableGraph::from_graph(b.build(probe).expect("a closed graph"));
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || case(&graph.run(&mat).expect("the stream runs")));
}

/// `Source(1 to 5)` behind a predicate that has no answer for 2, under `decider`.
fn without_an_answer(decider: SupervisionDecider) -> Source<i32> {
  Source::from_vec(vec![1, 2, 3, 4, 5])
    .try_take_while(|number| if *number == 2 { Err(Refused) } else { Ok(*number < 4) }, true)
    .with_attributes(Attributes::supervision_strategy(decider))
}

#[test]
fn an_outlet_takes_while_the_predicate_holds() {
  let below_three =
    |numbers: PortOps<'_, i32>, inlet| numbers.take_while(|number| *number < 3, false).unwrap().to(inlet).unwrap();
  wired(below_three, |probe| {
    probe.request(5).expect_next(1).expect_next(2).expect_complete();
  });
}

#[test]
fn an_outlet_takes_until_the_predicate_holds() {
  let until_three =
    |numbers: PortOps<'_, i32>, inlet| numbers.take_until(|number| *number == 3).unwrap().to(inlet).unwrap();
  wired(until_three, |probe| {
    probe.request(5).expect_next(1).expect_next(2).expect_next(3).expect_complete();
  });
}

#[test]
fn an_error_of_the_predicate_fails_the_stream_under_stop() {
  with_probe(&without_an_answer(SupervisionDecider::stopping()), |probe| {
    let error = probe.request(5).expect_next(1).expect_error();
    assert!(error.to_string().contains("no answer"), "{error}");
  });
}

#[test]
fn an_error_of_the_predicate_drops_its_element_under_resume_and_restart() {
  for decider in [SupervisionDecider::resuming(), SupervisionDecider::restarting()] {
    with_probe(&without_an_answer(decider), |probe| {
      probe.request(5).expect_next(1).expect_next(3).expect_next(4).expect_complete();
    });
  }
}
