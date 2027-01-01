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

//! Port of `stream-tests/.../scaladsl/FlowInterleaveSpec.scala` with the `commonTests` of
//! `BaseTwoStreamsSetup` (#1891).
//!
//! `a.interleave(b, n, eagerClose)` is `Interleave(2, n, eagerClose)` with detached inputs whose
//! inlet 0 takes `a` and inlet 1 takes `b` (`Flow.scala:3550-3575`). The `pending` case of the
//! original (`work with one delayed failed and one nonempty publisher`) stays pending under #1891.
//! The undocumented-output `work in example` case asserts the order its comment prints.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{
    junction::{Interleave, JunctionConfigError},
    GraphDsl,
  },
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::harness::{
  GraphTwoStreamsPublisher as Publisher, GraphTwoStreamsSetup as Setup,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSinkProbe, GraphSourceProbe, GraphVecSource};

const LIMIT: usize = 10_000;

fn interleave(b: &mut GraphDsl, segment_size: usize, eager_close: bool) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let shape = b.add_with_detached_inputs(Interleave::<i32>::new(2, segment_size, eager_close).unwrap()).unwrap();
  (shape.in_port(0), shape.in_port(1), shape.outlet())
}

fn fixture(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  interleave(b, 2, false)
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

fn interleave_vecs(left: Vec<i32>, right: Vec<i32>, segment_size: usize) -> Vec<i32> {
  let mut b = GraphDsl::new();
  let (l, r, out) = interleave(&mut b, segment_size, false);
  let left = b.add(GraphVecSource::new(left));
  let right = b.add(GraphVecSource::new(right));
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(left, l).unwrap();
  b.connect(right, r).unwrap();
  b.connect(out, sink).unwrap();
  let (interpreter, probe) = b.build(probe_mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  GraphInterpreterSpecKit::from_interpreter(interpreter, Default::default()).step_all();
  assert_eq!(probe.terminal(), Some(Ok(())));
  probe.elements()
}

#[test]
fn work_in_the_happy_case() {
  let mut b = GraphDsl::new();
  let (l1, r1, out1) = interleave(&mut b, 2, false);
  let (l2, r2, out2) = interleave(&mut b, 3, false);
  let s0 = b.add(GraphVecSource::new(0..=3));
  let s4 = b.add(GraphVecSource::new(4..=6));
  let s7 = b.add(GraphVecSource::new(7..=11));
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(s0, l1).unwrap();
  b.connect(s4, r1).unwrap();
  b.connect(out1, l2).unwrap();
  b.connect(s7, r2).unwrap();
  b.connect(out2, sink).unwrap();
  let (interpreter, probe) = b.build(probe_mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  GraphInterpreterSpecKit::from_interpreter(interpreter, Default::default()).step_all();
  assert_eq!(probe.elements(), vec![0, 1, 4, 7, 8, 9, 5, 2, 3, 10, 11, 6]);
  assert_eq!(probe.terminal(), Some(Ok(())));
}

#[test]
fn work_when_segment_size_is_not_equal_elements_in_stream() {
  assert_eq!(interleave_vecs(vec![0, 1, 2], vec![3, 4, 5], 2), vec![0, 1, 3, 4, 2, 5]);
}

struct EagerClose {
  kit: GraphInterpreterSpecKit,
  source1: usize,
  source2: usize,
  probe: usize,
  requested: usize,
  received: usize,
  events: Vec<InterpreterTestEvent>,
}

impl EagerClose {
  fn new() -> Self {
    let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut b = GraphDsl::new();
    let (l, r, out) = interleave(&mut b, 2, true);
    let source1 = b.add(GraphSourceProbe::<i32>::new("source1", log.clone()));
    let source2 = b.add(GraphSourceProbe::<i32>::new("source2", log.clone()));
    let probe = b.add(GraphSinkProbe::<i32>::new("probe", log.clone()));
    b.connect(source1, l).unwrap();
    b.connect(source2, r).unwrap();
    b.connect(out, probe).unwrap();
    let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    let kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
    Self {
      kit,
      source1: source1.stage(),
      source2: source2.stage(),
      probe: probe.stage(),
      requested: 0,
      received: 0,
      events: Vec::new(),
    }
  }

  /// Keeps one downstream request outstanding, like `request(10)` on a manual probe, and returns
  /// the events since the previous call.
  fn pump(&mut self) -> Vec<InterpreterTestEvent> {
    let mut events = Vec::new();
    loop {
      self.kit.step_all();
      let step = self.kit.last_events();
      self.received += step.iter().filter(|event| matches!(event, InterpreterTestEvent::OnNext(..))).count();
      events.extend(step);
      if self.requested > self.received || self.kit.interpreter().stage(self.probe).is_finalized() {
        break;
      }
      self.requested += 1;
      self.kit.request_downstream(self.probe, LIMIT);
    }
    self.events.extend(events.iter().cloned());
    events
  }

  /// Sends `value` from `source`; the kit's push fails unless `source` was requested first, which
  /// is Pekko's `expectRequest()` before `sendNext`.
  fn send(&mut self, source: usize, value: i32) -> Vec<InterpreterTestEvent> {
    self.kit.push_upstream(source, value, LIMIT);
    self.pump()
  }

  fn complete(&mut self, source: usize) -> Vec<InterpreterTestEvent> {
    self.kit.complete_upstream(source, LIMIT);
    self.pump()
  }

  fn probe_events(&self) -> Vec<InterpreterTestEvent> {
    self
      .events
      .iter()
      .filter(|event| matches!(event, InterpreterTestEvent::OnNext(..) | InterpreterTestEvent::OnComplete(_)))
      .cloned()
      .collect()
  }
}

fn request(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne(label.into())
}

fn probe_next(value: i32) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext("probe".into(), value.to_string())
}

fn probe_complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete("probe".into())
}

fn cancelled(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(label.into(), None)
}

#[test]
fn eager_close_true_first_stream_closed() {
  let mut t = EagerClose::new();
  let started = t.pump();
  assert!(started.contains(&request("source1")) && started.contains(&request("source2")), "eagerly pulls all inputs");
  t.send(t.source1, 0);
  t.send(t.source2, 10);
  t.send(t.source1, 1);
  t.send(t.source2, 11);
  t.send(t.source1, 2);
  let closing = t.complete(t.source1);
  assert_eq!(
    t.probe_events(),
    vec![probe_next(0), probe_next(1), probe_next(10), probe_next(11), probe_next(2), probe_complete()]
  );
  assert!(closing.contains(&cancelled("source2")));
}

#[test]
fn eager_close_true_non_current_upstream_closed() {
  let mut t = EagerClose::new();
  let started = t.pump();
  assert!(started.contains(&request("source1")) && started.contains(&request("source2")), "eagerly pulls all inputs");
  t.send(t.source1, 0);
  t.send(t.source2, 10);
  t.send(t.source1, 1);
  let closing = t.complete(t.source1);
  assert_eq!(t.probe_events(), vec![probe_next(0), probe_next(1), probe_next(10), probe_complete()]);
  assert!(closing.contains(&cancelled("source2")));
}

#[test]
fn eager_close_true_other_stream_closed() {
  let mut t = EagerClose::new();
  let started = t.pump();
  assert!(started.contains(&request("source1")) && started.contains(&request("source2")), "eagerly pulls all inputs");
  t.send(t.source1, 0);
  t.send(t.source2, 10);
  t.send(t.source1, 1);
  t.send(t.source2, 11);
  let closing = t.complete(t.source2);
  assert_eq!(t.probe_events(), vec![probe_next(0), probe_next(1), probe_next(10), probe_next(11), probe_complete()]);
  assert!(closing.contains(&cancelled("source1")));
}

#[test]
fn work_with_segment_size_1() {
  assert_eq!(interleave_vecs(vec![0, 1, 2], vec![3, 4, 5], 1), vec![0, 3, 1, 4, 2, 5]);
}

#[test]
fn not_work_with_segment_size_0() {
  assert_eq!(Interleave::<i32>::new(2, 0, false).err(), Some(JunctionConfigError::ZeroSegmentSize));
}

#[test]
fn not_work_when_segment_size_is_greater_than_stream_elements() {
  assert_eq!(interleave_vecs((0..=2).collect(), (3..=15).collect(), 10), (0..=15).collect::<Vec<_>>());
  let expected: Vec<i32> = (1..=10).chain(21..=25).chain(11..=20).collect();
  assert_eq!(interleave_vecs((1..=20).collect(), (21..=25).collect(), 10), expected);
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
  assert_eq!(*setup.request_n(4), vec![next(1), next(2), next(3), next(4), complete()]);
}

#[test]
fn work_with_one_immediately_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::Completed, Publisher::Nonempty(vec![1, 2, 3, 4]));
  expect_one_to_four(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::Completed);
}

#[test]
fn work_with_one_delayed_completed_and_one_nonempty_publisher() {
  expect_one_to_four(Publisher::SoonToComplete, Publisher::Nonempty(vec![1, 2, 3, 4]));
  expect_one_to_four(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::SoonToComplete);
}

#[test]
fn work_with_one_immediately_failed_and_one_nonempty_publisher() {
  assert_eq!(
    *Setup::new(Publisher::Failed, Publisher::Nonempty(vec![1, 2, 3, 4]), fixture).request_n(4),
    vec![error()]
  );
  let events = Setup::new(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::Failed, fixture).request_n(4);
  let error_at = events.iter().position(|event| *event == error()).expect("error is signalled");
  assert!(error_at <= 2, "at most 1 and 2 come before the error: {events:?}");
  assert_eq!(events[..error_at], [next(1), next(2)][..error_at]);
}

// Upstream leaves this case `pending` as nondeterministic. Interleave fails the stage on the failed input,
// so the observable envelope is an in-order prefix of the nonempty input followed by the error.
fn expect_prefix_then_error(events: DropOneByOne<Vec<InterpreterTestEvent>>) {
  let error_at = events.iter().position(|event| *event == error()).expect("error is signalled");
  assert_eq!(error_at, events.len() - 1, "nothing follows the error: {events:?}");
  let prefix: Vec<_> = (1..=4).map(next).take(error_at).collect();
  assert_eq!(events[..error_at], prefix[..], "elements before the error come in order: {events:?}");
}

#[test]
fn one_delayed_failed_and_one_nonempty_publisher_fail_after_an_in_order_prefix() {
  expect_prefix_then_error(
    Setup::new(Publisher::SoonToFail, Publisher::Nonempty(vec![1, 2, 3, 4]), fixture).request_n(4),
  );
  expect_prefix_then_error(
    Setup::new(Publisher::Nonempty(vec![1, 2, 3, 4]), Publisher::SoonToFail, fixture).request_n(4),
  );
}

#[test]
fn pass_along_early_cancellation() {
  let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let (l, r, out) = fixture(&mut b);
  let up1 = b.add(GraphSourceProbe::<i32>::new("up1", log.clone()));
  let up2 = b.add(GraphSourceProbe::<i32>::new("up2", log.clone()));
  let down = b.add(GraphSinkProbe::<i32>::new("down", log.clone()));
  b.connect(up1, l).unwrap();
  b.connect(up2, r).unwrap();
  b.connect(out, down).unwrap();
  let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
  kit.last_events();
  kit.cancel_downstream(down.stage(), None, LIMIT);
  let events = kit.last_events();
  assert!(events.contains(&InterpreterTestEvent::Cancel("up1".into(), None)));
  assert!(events.contains(&InterpreterTestEvent::Cancel("up2".into(), None)));
}

#[test]
fn work_in_example() {
  assert_eq!(interleave_vecs(vec![1, 2, 3, 4], vec![10, 20, 30, 40], 2), vec![1, 2, 10, 20, 3, 4, 30, 40]);
}
