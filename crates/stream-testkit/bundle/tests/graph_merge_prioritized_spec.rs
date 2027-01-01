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

//! Port of `stream-tests/.../scaladsl/GraphMergePrioritizedSpec.scala` with the `commonTests` of
//! `BaseTwoStreamsSetup` (#1891).
//!
//! `Flow.initialDelay` in front of the probe only makes all inputs wait in Pekko; here every
//! `request(1)` runs the interpreter to quiescence, so all inputs wait before each selection.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{junction::MergePrioritized, GraphDsl},
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::harness::{
  GraphTwoStreamsPublisher as Publisher, GraphTwoStreamsSetup as Setup,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphVecSource};

fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let merge = b.add(MergePrioritized::<i32>::new(&[2, 8], false).unwrap());
  (merge.in_port(0), merge.in_port(1), merge.outlet())
}

fn complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(Setup::SUBSCRIBER.into())
}

fn error() -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(Setup::SUBSCRIBER.into(), Publisher::test_exception())
}

#[test]
fn work_with_two_immediately_completed_publishers() {
  assert_eq!(*Setup::new(Publisher::Completed, Publisher::Completed, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_delayed_completed_publishers() {
  assert_eq!(*Setup::new(Publisher::SoonToComplete, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_delayed_completed_publisher() {
  assert_eq!(*Setup::new(Publisher::Completed, Publisher::SoonToComplete, fixture).events(), vec![complete()]);
}

#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_eq!(*Setup::new(Publisher::Failed, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_eq!(*Setup::new(Publisher::SoonToFail, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_1() {
  assert_eq!(*Setup::new(Publisher::SoonToFail, Publisher::Failed, fixture).events(), vec![error()]);
}

#[test]
fn work_with_one_immediately_failed_and_one_delayed_failed_publisher_case_2() {
  assert_eq!(*Setup::new(Publisher::Failed, Publisher::SoonToFail, fixture).events(), vec![error()]);
}

fn three_source_merge(sources: [Vec<i32>; 3], priorities: &[u64], take: usize) -> Vec<i32> {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let merge = b.add(MergePrioritized::<i32>::new(priorities, false).unwrap());
  for (index, elements) in sources.into_iter().enumerate() {
    let source = b.add(GraphVecSource::new(elements));
    b.connect(source, merge.in_port(index)).unwrap();
  }
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(merge.outlet(), probe).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  kit.step_all();
  let mut collected = Vec::with_capacity(take);
  for _ in 0..take {
    kit.request_downstream(probe.stage(), 1_000);
    collected.extend(kit.last_events().into_iter().filter_map(|event| match event {
      | InterpreterTestEvent::OnNext(_, value) => value.parse::<i32>().ok(),
      | _ => None,
    }));
  }
  collected
}

fn count(collected: &[i32], value: i32) -> f64 {
  collected.iter().filter(|v| **v == value).count() as f64
}

#[test]
fn stream_data_from_all_sources() {
  let mut collected = three_source_merge([vec![1, 2, 3], vec![4, 5, 6], vec![7, 8, 9]], &[6, 3, 1], 9);
  collected.sort_unstable();
  assert_eq!(collected, (1..=9).collect::<Vec<_>>());
}

#[test]
fn stream_data_with_priority() {
  let n = 20_000;
  let collected = three_source_merge([vec![1; n], vec![2; n], vec![3; n]], &[6, 3, 1], n);
  let (ones, twos, threes) = (count(&collected, 1), count(&collected, 2), count(&collected, 3));
  assert!((ones / twos - 2.0).abs() <= 1.0, "ones/twos = {}", ones / twos);
  assert!((ones / threes - 6.0).abs() <= 1.0, "ones/threes = {}", ones / threes);
  assert!((twos / threes - 3.0).abs() <= 1.0, "twos/threes = {}", twos / threes);
}

#[test]
fn stream_data_when_only_one_source_produces() {
  let collected = three_source_merge([vec![1; 10], vec![], vec![]], &[6, 3, 1], 10);
  assert_eq!(collected, vec![1; 10]);
}

#[test]
fn stream_data_with_priority_when_only_two_sources_produce() {
  let n = 20_000;
  let collected = three_source_merge([vec![1; n], vec![2; n], vec![]], &[6, 3, 1], n);
  assert_eq!(count(&collected, 3), 0.0);
  assert!((count(&collected, 1) / count(&collected, 2) - 2.0).abs() <= 1.0);
}
