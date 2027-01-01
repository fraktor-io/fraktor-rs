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

//! Port of `stream-tests/.../scaladsl/GraphConcatSpec.scala` with the `commonTests` of
//! `BaseTwoStreamsSetup` (#1891).
//!
//! `Concat()` puts a detacher in front of each input (`GraphDsl::add_with_detached_inputs`);
//! `Source.future` failing later becomes a `GraphSourceProbe` failed by the test.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{junction::Concat, GraphDsl},
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::harness::{
  GraphTwoStreamsPublisher as Publisher, GraphTwoStreamsSetup as Setup,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe, GraphVecSource};

const LIMIT: usize = 10_000;

fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let concat = b.add_with_detached_inputs(Concat::<i32>::new(2).unwrap()).unwrap();
  (concat.in_port(0), concat.in_port(1), concat.outlet())
}

fn next(value: i32) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(Setup::SUBSCRIBER.into(), value.to_string())
}

fn complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(Setup::SUBSCRIBER.into())
}

fn error() -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(Setup::SUBSCRIBER.into(), Publisher::test_exception())
}

fn nonempty() -> Publisher {
  Publisher::Nonempty(vec![1, 2, 3, 4])
}

#[test]
fn work_in_the_happy_case() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let concat1 = b.add_with_detached_inputs(Concat::<i32>::new(2).unwrap()).unwrap();
  let concat2 = b.add_with_detached_inputs(Concat::<i32>::new(2).unwrap()).unwrap();
  let empty = b.add(GraphVecSource::<i32>::new([]));
  let one_to_four = b.add(GraphVecSource::new(1..=4));
  let five_to_ten = b.add(GraphVecSource::new(5..=10));
  let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
  b.connect(empty, concat1.in_port(0)).unwrap();
  b.connect(one_to_four, concat1.in_port(1)).unwrap();
  b.connect(concat1.outlet(), concat2.in_port(0)).unwrap();
  b.connect(five_to_ten, concat2.in_port(1)).unwrap();
  b.connect(concat2.outlet(), probe).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  let mut events = Vec::new();
  for _ in 1..=10 {
    kit.request_downstream(probe.stage(), LIMIT);
    events.extend(kit.last_events());
  }
  let mut expected: Vec<_> = (1..=10).map(|i| InterpreterTestEvent::OnNext("probe".into(), i.to_string())).collect();
  expected.push(InterpreterTestEvent::OnComplete("probe".into()));
  assert_eq!(events, expected);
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

fn expect_one_to_four(left: Publisher, right: Publisher) {
  let mut setup = Setup::new(left, right, fixture);
  assert_eq!(*setup.request_n(5), vec![next(1), next(2), next(3), next(4), complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::Completed, nonempty());
  expect_one_to_four(nonempty(), Publisher::Completed);
}

#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::SoonToComplete, nonempty());
  expect_one_to_four(nonempty(), Publisher::SoonToComplete);
}

fn expect_prefix_then_error(events: DropOneByOne<Vec<InterpreterTestEvent>>) {
  let error_at = events.iter().position(|event| *event == error()).expect("error is signalled");
  assert_eq!(error_at, events.len() - 1, "nothing follows the error: {events:?}");
  let prefix: Vec<_> = (1..=4).map(next).take(error_at).collect();
  assert_eq!(events[..error_at], prefix[..], "elements before the error come in order");
}

#[test]
fn work_with_one_immediately_failed_and_one_nonempty_publisher() {
  assert_eq!(*Setup::new(Publisher::Failed, nonempty(), fixture).events(), vec![error()]);
  expect_prefix_then_error(Setup::new(nonempty(), Publisher::Failed, fixture).request_n(5));
}

#[test]
fn work_with_one_nonempty_and_one_delayed_failed_publisher() {
  expect_prefix_then_error(Setup::new(nonempty(), Publisher::SoonToFail, fixture).request_n(5));
}

#[test]
fn work_with_one_delayed_failed_and_one_nonempty_publisher() {
  assert_eq!(*Setup::new(Publisher::SoonToFail, nonempty(), fixture).events(), vec![error()]);
}

#[test]
fn correctly_handle_async_errors_in_secondary_upstream() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let concat = fixture(&mut b);
  let first = b.add(GraphVecSource::new([1, 2, 3]));
  let promise = b.add(GraphSourceProbe::<i32>::new("promise", log.clone()));
  let subscriber = b.add(GraphSinkProbe::<i32>::new(Setup::SUBSCRIBER, log.clone()));
  b.connect(first, concat.0).unwrap();
  b.connect(promise, concat.1).unwrap();
  b.connect(concat.2, subscriber).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  let mut events = Vec::new();
  for _ in 0..4 {
    kit.request_downstream(subscriber.stage(), LIMIT);
    events.extend(kit.last_events());
  }
  let nexts: Vec<_> =
    events.iter().filter(|event| matches!(event, InterpreterTestEvent::OnNext(..))).cloned().collect();
  assert_eq!(nexts, vec![next(1), next(2), next(3)]);
  kit.fail_upstream(promise.stage(), Publisher::test_exception(), LIMIT);
  assert!(kit.last_events().contains(&error()));
}
