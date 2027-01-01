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

//! Port of `stream-tests/.../scaladsl/GraphBalanceSpec.scala` (#1891).
//!
//! `TestSubscriber` / `Sink.asPublisher` probes become `GraphSinkProbe`s that request one element
//! at a time; `Sink.head` / `Sink.fold` after `grouped` become `GraphSeqSink`s.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{junction::Balance, GraphDsl, StageRef},
  shape::UniformFanOutShape,
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSinkProbe, GraphSourceProbe, GraphVecSource};

type Log = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;

const LIMIT: usize = 10_000;

fn log() -> Log {
  Arc::new(Mutex::new(DropOneByOne(Vec::new())))
}

fn run(b: GraphDsl, log: Log) -> GraphInterpreterSpecKit {
  let (interpreter, _) =
    b.build_closed().expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  GraphInterpreterSpecKit::from_interpreter(interpreter, log)
}

fn next(label: &str, value: i32) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(label.into(), value.to_string())
}

fn complete(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(label.into())
}

fn request(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne(label.into())
}

fn cancel(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(label.into(), None)
}

fn probes(b: &mut GraphDsl, balance: &UniformFanOutShape<i32>, log: &Log) -> Vec<usize> {
  (0..balance.outlets().len())
    .map(|index| {
      let sink = b.add(GraphSinkProbe::<i32>::new(format!("c{}", index + 1), log.clone()));
      b.connect(balance.out(index), sink).unwrap();
      sink.stage()
    })
    .collect()
}

fn with_vec_source(elements: Vec<i32>, balance: Balance<i32>) -> (GraphInterpreterSpecKit, Vec<usize>) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(elements));
  let balance = b.add(balance);
  b.connect(source, balance.inlet()).unwrap();
  let sinks = probes(&mut b, &balance, &log);
  (run(b, log), sinks)
}

fn with_probe_source(balance: Balance<i32>) -> (GraphInterpreterSpecKit, usize, Vec<usize>) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphSourceProbe::<i32>::new("p1", log.clone()));
  let balance = b.add(balance);
  b.connect(source, balance.inlet()).unwrap();
  let sinks = probes(&mut b, &balance, &log);
  (run(b, log), source.stage(), sinks)
}

#[test]
fn balance_between_subscribers_which_signal_demand() {
  let (mut kit, c) = with_vec_source(vec![1, 2, 3], Balance::new(2, false).unwrap());
  kit.request_downstream(c[0], LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1)]);
  kit.request_downstream(c[1], LIMIT);
  kit.request_downstream(c[1], LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 2), next("c2", 3), complete("c1"), complete("c2")]);
}

#[test]
fn support_waiting_for_demand_from_all_downstream_subscriptions() {
  let (mut kit, s) = with_vec_source(vec![1, 2, 3], Balance::new(2, true).unwrap());
  kit.request_downstream(s[0], LIMIT);
  assert!(kit.last_events().is_empty(), "s1 waits for demand from s2");
  kit.request_downstream(s[1], LIMIT);
  kit.request_downstream(s[1], LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1), next("c2", 2), next("c2", 3), complete("c1"), complete("c2")]);
}

#[test]
fn support_waiting_for_demand_from_all_non_cancelled_downstream_subscriptions() {
  let (mut kit, s) = with_vec_source(vec![1, 2, 3], Balance::new(3, true).unwrap());
  kit.request_downstream(s[0], LIMIT);
  kit.request_downstream(s[1], LIMIT);
  assert!(kit.last_events().is_empty(), "s3 has not signalled demand yet");
  kit.cancel_downstream(s[2], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1), next("c2", 2)]);
  kit.request_downstream(s[1], LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 3), complete("c1"), complete("c2")]);
}

#[test]
fn work_with_one_way_merge() {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(1..=3));
  let balance = b.add(Balance::<i32>::new(1, false).unwrap());
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(source, balance.inlet()).unwrap();
  b.connect(balance.out(0), sink).unwrap();
  let (interpreter, probe) =
    b.build(probe_mat).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  GraphInterpreterSpecKit::from_interpreter(interpreter, log()).step_all();
  assert_eq!(probe.elements(), vec![1, 2, 3]);
}

fn fan_out_to_seq_sinks(elements: Vec<i32>, balance: Balance<i32>) -> Vec<GraphSeqResult<i32>> {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(elements));
  let balance = b.add(balance);
  b.connect(source, balance.inlet()).unwrap();
  let shared_sink = StageRef::from(GraphSeqSink::<i32>::new());
  let empty = b.not_used();
  let mut mats = b.map(empty, |_| Vec::new()).unwrap();
  for index in 0..balance.outlets().len() {
    let (inlet, mat) = b.add_mat::<GraphSeqSink<i32>>(shared_sink.clone());
    b.connect(balance.out(index), inlet).unwrap();
    mats = b
      .combine(mats, mat, |mut acc, item| {
        acc.push(item);
        acc
      })
      .unwrap();
  }
  let (interpreter, sinks) =
    b.build(mats).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log());
  kit.interpreter_mut().execute(10_000_000);
  sinks
}

#[test]
fn work_with_5_way_balance() {
  let sinks = fan_out_to_seq_sinks((0..=14).collect(), Balance::new(5, true).unwrap());
  let mut all: Vec<i32> = sinks.iter().flat_map(GraphSeqResult::elements).collect();
  all.sort_unstable();
  assert_eq!(all, (0..=14).collect::<Vec<_>>());
}

#[test]
fn balance_between_all_three_outputs() {
  let per_sink = 10_000;
  let sinks = fan_out_to_seq_sinks(vec![1; per_sink * 3], Balance::new(3, true).unwrap());
  let sums: Vec<usize> = sinks.iter().map(|sink| sink.elements().len()).collect();
  assert!(!sums.contains(&0), "every output receives elements: {sums:?}");
  assert_eq!(sums.iter().sum::<usize>(), per_sink * 3);
}

#[test]
fn fairly_balance_between_three_outputs() {
  let (mut kit, p) = with_vec_source((1..=7).collect(), Balance::new(3, false).unwrap());
  let mut events = Vec::new();
  for (probe, value) in [(0, 1), (1, 2), (2, 3), (1, 4), (0, 5), (2, 6), (0, 7)] {
    kit.request_downstream(p[probe], LIMIT);
    let step = kit.last_events();
    assert_eq!(step.first(), Some(&next(&format!("c{}", probe + 1), value)), "requestNext({value})");
    events.extend(step);
  }
  let completions: Vec<_> =
    events.into_iter().filter(|event| matches!(event, InterpreterTestEvent::OnComplete(_))).collect();
  assert_eq!(completions.len(), 3, "p1, p2 and p3 expect completion: {completions:?}");
  for label in ["c1", "c2", "c3"] {
    assert!(completions.contains(&complete(label)));
  }
}

#[test]
fn produce_to_second_even_though_first_cancels() {
  let (mut kit, c) = with_vec_source(vec![1, 2, 3], Balance::new(2, false).unwrap());
  kit.cancel_downstream(c[0], None, LIMIT);
  for _ in 0..3 {
    kit.request_downstream(c[1], LIMIT);
  }
  assert_eq!(*kit.last_events(), vec![next("c2", 1), next("c2", 2), next("c2", 3), complete("c2")]);
}

#[test]
fn produce_to_first_even_though_second_cancels() {
  let (mut kit, c) = with_vec_source(vec![1, 2, 3], Balance::new(2, false).unwrap());
  kit.cancel_downstream(c[1], None, LIMIT);
  for _ in 0..3 {
    kit.request_downstream(c[0], LIMIT);
  }
  assert_eq!(*kit.last_events(), vec![next("c1", 1), next("c1", 2), next("c1", 3), complete("c1")]);
}

#[test]
fn cancel_upstream_when_all_downstreams_cancel_if_eager_cancel_is_false() {
  let (mut kit, p1, c) = with_probe_source(Balance::new(2, false).unwrap());
  kit.request_downstream(c[0], LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1")]);
  kit.push_upstream(p1, 1, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1)]);
  kit.request_downstream(c[1], LIMIT);
  kit.push_upstream(p1, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1"), next("c2", 2)]);
  kit.cancel_downstream(c[0], None, LIMIT);
  assert!(kit.last_events().is_empty(), "one running output keeps upstream open");
  kit.cancel_downstream(c[1], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1")]);
}

#[test]
fn cancel_upstream_when_any_downstream_cancel_if_eager_cancel_is_true() {
  let (mut kit, p1, c) = with_probe_source(Balance::with_eager_cancel(2, false, true).unwrap());
  kit.request_downstream(c[0], LIMIT);
  kit.push_upstream(p1, 1, LIMIT);
  kit.request_downstream(c[1], LIMIT);
  kit.push_upstream(p1, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1"), next("c1", 1), request("p1"), next("c2", 2)]);
  kit.cancel_downstream(c[0], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1"), complete("c2")]);
}

#[test]
fn not_push_output_twice() {
  let (mut kit, p1, c) = with_probe_source(Balance::new(2, false).unwrap());
  kit.request_downstream(c[0], LIMIT);
  kit.push_upstream(p1, 1, LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1"), next("c1", 1)]);
  kit.request_downstream(c[1], LIMIT);
  kit.cancel_downstream(c[1], None, LIMIT);
  kit.push_upstream(p1, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1")], "the element for the cancelled output is not pushed");
  kit.cancel_downstream(c[0], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1")]);
}

#[test]
fn not_dequeue_from_empty_outlet_buffer() {
  let (mut kit, p1, c) = with_probe_source(Balance::new(3, false).unwrap());
  kit.request_downstream(c[0], LIMIT);
  kit.cancel_downstream(c[0], None, LIMIT);
  kit.request_downstream(c[1], LIMIT);
  kit.cancel_downstream(c[1], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![request("p1")]);
  kit.push_upstream(p1, 1, LIMIT);
  kit.request_downstream(c[2], LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c3", 1)]);
  kit.cancel_downstream(c[2], None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1")]);
}
