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

//! Port of `stream-tests/.../scaladsl/GraphMergePreferredSpec.scala` with the `commonTests` of
//! `BaseTwoStreamsSetup` (Pekko v2.0.0).
//!
//! A probe that asks for one element stands in for `Sink.head`. The two "disallow" cases check the
//! kind of the error only: `GraphWiringError::AlreadyWired` does not name the port.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  graph_ops::{junction::MergePreferred, GraphDsl},
  shape::{Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::graph::harness::{
  GraphTwoStreamsPublisher as Publisher, GraphTwoStreamsSetup as Setup,
};
use fraktor_stream_testkit::testkit::{graph::InterpreterTestEvent, TestSink};

use super::{interpreter_spec::grouped, stream_system::StreamSystem};

/// The fixture of the spec (`GraphMergePreferredSpec.scala:27-38`).
fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let merge = b.add(MergePreferred::<i32>::new(1, false).unwrap());
  (merge.preferred(), merge.in_port(0), merge.outlet())
}

fn complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(Setup::SUBSCRIBER.into())
}

fn error() -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(Setup::SUBSCRIBER.into(), Publisher::TEST_EXCEPTION.into())
}

#[test]
fn work_with_two_immediately_completed_publishers() {
  assert_eq!(Setup::new(Publisher::Completed, Publisher::Completed, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_delayed_completed_publishers() {
  assert_eq!(Setup::new(Publisher::SoonToComplete, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_delayed_completed_publisher() {
  assert_eq!(Setup::new(Publisher::Completed, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_eq!(Setup::new(Publisher::Failed, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_eq!(Setup::new(Publisher::SoonToFail, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_1() {
  assert_eq!(Setup::new(Publisher::SoonToFail, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_2() {
  assert_eq!(Setup::new(Publisher::Failed, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

/// The first group of `size` elements that a merge of `preferred` and three `secondary` sources gives.
fn first_group(preferred: Vec<i32>, secondary: [Vec<i32>; 3], size: u64) -> Vec<i32> {
  let mut b = GraphDsl::new();
  let merge = b.add(MergePreferred::<i32>::new(3, false).unwrap());
  assert_eq!(merge.secondary_ports(), 3);
  let inlets = [merge.preferred(), merge.in_port(0), merge.in_port(1), merge.in_port(2)];
  for (elements, inlet) in [preferred].into_iter().chain(secondary).zip(inlets) {
    let (source, mat) = Source::from_vec(elements).graph().add_to(&mut b).unwrap();
    b.discard(mat).unwrap();
    b.connect(source, inlet).unwrap();
  }
  let (groups, mat) = grouped(size).graph().add_to(&mut b).unwrap();
  b.discard(mat).unwrap();
  let (sink, probe) = TestSink::probe::<Vec<i32>>().graph().add_to(&mut b).unwrap();
  b.connect(merge.outlet(), groups.inlet()).unwrap();
  b.connect(groups.outlet(), sink).unwrap();

  let system = StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid input buffer"));
  let probe = system.materialize_graph(&b.build(probe).unwrap()).expect("the stream runs");
  let group = probe.request(1).expect_next_n(1).remove(0);
  probe.cancel();
  group
}

/// Prefer selected input more than others (`GraphMergePreferredSpec.scala:42-62`).
#[test]
fn prefer_selected_input_more_than_others() {
  let num_elements = 10_000_usize;
  let aux = || vec![2; num_elements];
  let group = first_group(vec![1; num_elements], [aux(), aux(), aux()], 20_000);
  assert_eq!(group.len(), num_elements * 2);
  assert_eq!(group.iter().filter(|element| **element == 1).count(), num_elements);
}

/// Eventually pass through all elements without corrupting the ordering
/// (`GraphMergePreferredSpec.scala:64-85`).
#[test]
fn eventually_pass_through_all_elements_without_corrupting_the_ordering() {
  let secondary = [(101..=200).collect(), (201..=300).collect(), (301..=400).collect()];
  let group = first_group((1..=100).collect(), secondary, 500);
  assert_eq!(group.len(), 400);
  for first in [1, 101, 201, 301] {
    let of_one_source: Vec<i32> = (first..first + 100).collect();
    let received: Vec<i32> = group.iter().copied().filter(|element| of_one_source.contains(element)).collect();
    assert_eq!(received, of_one_source);
  }
}

/// Disallow multiple preferred inputs (`GraphMergePreferredSpec.scala:87-102`).
#[test]
fn disallow_multiple_preferred_inputs() {
  let mut b = GraphDsl::new();
  let merge = b.add(MergePreferred::<i32>::new(1, false).unwrap());
  let source = Source::from_vec(vec![0, 1, 2, 3]);
  let (first, _) = source.graph().add_to(&mut b).unwrap();
  let (second, _) = source.graph().add_to(&mut b).unwrap();
  b.connect(first, merge.preferred()).unwrap();
  let refused = b.connect(second, merge.preferred()).unwrap_err();
  assert_eq!(format!("{refused:?}"), "AlreadyWired");
}

/// Disallow multiple outputs (`GraphMergePreferredSpec.scala:104-119`).
#[test]
fn disallow_multiple_outputs() {
  let mut b = GraphDsl::new();
  let merge = b.add(MergePreferred::<i32>::new(1, false).unwrap());
  let sink = Sink::<i32, _>::ignore();
  let (first, _) = sink.graph().add_to(&mut b).unwrap();
  let (second, _) = sink.graph().add_to(&mut b).unwrap();
  b.connect(merge.outlet(), first).unwrap();
  let refused = b.connect(merge.outlet(), second).unwrap_err();
  assert_eq!(format!("{refused:?}"), "AlreadyWired");
}
