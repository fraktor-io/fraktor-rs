// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/GraphZipLatestSpec.scala` (Pekko v2.0.0).
//!
//! `forAll(Gen.oneOf(first, second))` runs both selections. `Source.zipLatest` is the junction with the
//! other source on its second inlet, as `zipLatestGraph` builds it (`Flow.scala:3285-3293`).

extern crate fraktor_actor;

use std::{fmt::Debug, sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::StreamError,
  graph_ops::{zip_unzip::ZipLatest, GraphDsl, GraphFragment},
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{
  junction_streams::{
    connect_probe, connect_publisher, connect_source, expect_subscription_and_complete, expect_subscription_and_error,
    run_closed,
  },
  scaladsl_window::expect_no_message_for,
  stage_blueprint::await_seq,
  stream_system::StreamSystem,
};

const SOME_STRING: &str = "someString";
const SOME_INT: i32 = 1;

/// `pekko.test.expect-no-message-default`. The original looks only at what has already arrived
/// (`expectNoMessage(0.seconds)`), which misses a pair that the threads of the system emit later.
const SILENCE: Duration = Duration::from_millis(100);

/// `new ZipLatest()` completes eagerly (`Graph.scala:1140-1142`).
const EAGER_COMPLETE: bool = true;

struct TestGraph<A, B> {
  probe: Arc<TestSubscriber<(A, B)>>,
  left: Arc<TestPublisher<A>>,
  right: Arc<TestPublisher<B>>,
  _system: StreamSystem,
}

/// `testGraph` (`GraphZipLatestSpec.scala:296-307`).
fn test_graph<A, B>() -> TestGraph<A, B>
where
  A: Clone + PartialEq + Debug + Send + 'static,
  B: Clone + PartialEq + Debug + Send + 'static,
{
  let system = StreamSystem::start();
  let (probe, left, right) = (TestSubscriber::probe(), TestPublisher::probe(), TestPublisher::probe());
  let mut b = GraphDsl::new();
  let zip_latest = b.add(ZipLatest::<A, B>::new(EAGER_COMPLETE));
  connect_publisher(&mut b, left.clone(), zip_latest.in0());
  connect_publisher(&mut b, right.clone(), zip_latest.in1());
  connect_probe(&mut b, zip_latest.out(), &probe);
  run_closed(b, &system);
  TestGraph { probe, left, right, _system: system }
}

#[derive(Clone, Copy)]
enum Select {
  First,
  Second,
}

impl Select {
  const ALL: [Self; 2] = [Self::First, Self::Second];

  /// `select((bools, ints)).sendComplete()`, which first waits for the subscription if no element was sent.
  fn complete(self, graph: &TestGraph<bool, i32>, subscribed: bool) {
    match self {
      | Self::First => end(&graph.left, subscribed, None),
      | Self::Second => end(&graph.right, subscribed, None),
    }
  }

  fn fail(self, graph: &TestGraph<bool, i32>, error: &StreamError) {
    match self {
      | Self::First => end(&graph.left, false, Some(error)),
      | Self::Second => end(&graph.right, false, Some(error)),
    }
  }
}

fn end<T: Send + 'static>(publisher: &TestPublisher<T>, subscribed: bool, error: Option<&StreamError>) {
  if !subscribed {
    publisher.expect_subscription();
  }
  match error {
    | Some(error) => publisher.send_error(error.clone()),
    | None => publisher.send_complete(),
  }
}

#[test]
fn only_emit_when_at_least_one_pair_is_available() {
  let TestGraph { probe, left: bools, right: ints, _system } = test_graph::<bool, i32>();
  probe.request(1);
  bools.send_next(true);
  expect_no_message_for(&probe, SILENCE);
  ints.send_next(1);
  probe.expect_next((true, 1));
  probe.cancel();
}

#[test]
fn emits_as_soon_as_one_source_is_available() {
  let TestGraph { probe, left: bools, right: ints, _system } = test_graph::<bool, i32>();
  probe.request(3);
  bools.send_next(true);
  ints.send_next(1);
  ints.send_next(1);
  ints.send_next(1);
  probe.expect_next((true, 1));
  probe.expect_next((true, 1));
  probe.expect_next((true, 1));
  probe.cancel();
}

#[test]
fn does_not_emit_the_same_pair_upon_two_pulls_with_value_types() {
  let TestGraph { probe, left: bools, right: ints, _system } = test_graph::<bool, i32>();
  probe.request(1);
  bools.send_next(true);
  ints.send_next(1);
  probe.expect_next((true, 1));
  probe.request(1);
  expect_no_message_for(&probe, SILENCE);
  bools.send_complete();
  probe.expect_complete();
}

#[test]
fn does_not_emit_the_same_pair_upon_two_pulls_with_reference_types() {
  let a = SOME_STRING.to_string();
  let b = Some(Arc::new(SOME_INT));
  let TestGraph { probe, left, right, _system } = test_graph::<String, Option<Arc<i32>>>();
  probe.request(1);
  left.send_next(a.clone());
  right.send_next(b.clone());
  probe.expect_next((a, b));
  probe.request(1);
  expect_no_message_for(&probe, SILENCE);
  left.send_complete();
  probe.expect_complete();
}

#[test]
fn does_not_de_duplicate_instances_based_on_value() {
  let [a1, a2, a3] = [SOME_STRING; 3];
  let [b1, b2] = [SOME_INT; 2];
  let TestGraph { probe, left, right, _system } = test_graph::<&'static str, i32>();
  probe.request(4);
  left.send_next(a1);
  right.send_next(b1);
  probe.expect_next((a1, b1));
  left.send_next(a2);
  probe.expect_next((a2, b1));
  left.send_next(a3);
  probe.expect_next((a3, b1));
  right.send_next(b2);
  probe.expect_next((a3, b2));
  probe.cancel();
}

#[test]
fn complete_when_either_source_completes() {
  for select in Select::ALL {
    let graph = test_graph();
    select.complete(&graph, false);
    expect_subscription_and_complete(&graph.probe);
  }
}

#[test]
fn complete_when_either_source_completes_and_requesting_element() {
  for select in Select::ALL {
    let graph = test_graph();
    select.complete(&graph, false);
    graph.probe.request(1);
    graph.probe.expect_complete();
  }
}

#[test]
fn complete_when_either_source_completes_with_some_pending_element() {
  for select in Select::ALL {
    let graph = test_graph();
    graph.left.send_next(true);
    graph.right.send_next(1);
    select.complete(&graph, true);
    graph.probe.request(1).expect_next((true, 1));
    graph.probe.expect_complete();
  }
}

#[test]
fn complete_when_one_quickly_completes_without_any_elements() {
  let system = StreamSystem::start();
  let immediately_completing = Source::from_graph(GraphFragment::new(|b| {
    let zip_latest = b.add(ZipLatest::<i32, i32>::new(EAGER_COMPLETE));
    connect_source(b, &Source::single(3), zip_latest.in0());
    connect_source(b, &Source::from_vec(Vec::new()), zip_latest.in1());
    Ok((zip_latest.out(), b.not_used()))
  }));
  assert_eq!(await_seq(&immediately_completing, &system), []);
}

#[test]
fn complete_when_one_source_completes_and_the_other_continues_pushing() {
  let TestGraph { probe, left: bools, right: ints, _system } = test_graph::<bool, i32>();
  bools.send_next(true);
  ints.send_next(1);
  bools.send_complete();
  ints.send_next(10);
  ints.send_next(10);
  probe.request(1).expect_next((true, 1));
  probe.expect_complete();
}

#[test]
fn complete_if_no_pending_demand() {
  for select in Select::ALL {
    let graph = test_graph();
    graph.probe.request(1);
    graph.left.send_next(true);
    graph.right.send_next(1);
    graph.probe.expect_next((true, 1));
    select.complete(&graph, true);
    graph.probe.expect_complete();
  }
}

#[test]
fn fail_when_either_source_has_error() {
  for select in Select::ALL {
    let graph = test_graph();
    let error = StreamError::from_message("RuntimeException");
    select.fail(&graph, &error);
    expect_subscription_and_error(&graph.probe, &error);
  }
}

#[test]
fn emit_even_if_pair_is_the_same() {
  let TestGraph { probe, left: bools, right: ints, _system } = test_graph::<bool, i32>();
  probe.request(2);
  bools.send_next(true);
  ints.send_next(1);
  ints.send_next(1);
  bools.send_complete();
  ints.send_complete();
  probe.expect_next((true, 1));
  probe.expect_next((true, 1));
  probe.expect_complete();
}

#[test]
fn emit_combined_elements_in_proper_order() {
  let TestGraph { probe, left: first_digits, right: second_digits, _system } = test_graph::<i32, i32>();
  for first_digit in 0..=9 {
    first_digits.send_next(first_digit);
    for second_digit in 0..=9 {
      second_digits.send_next(second_digit);
      probe.request(1);
      probe.expect_next((first_digit, second_digit));
    }
  }
  probe.cancel();
}
