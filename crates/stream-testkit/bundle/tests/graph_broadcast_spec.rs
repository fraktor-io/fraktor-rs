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

//! Port of `stream-tests/.../scaladsl/GraphBroadcastSpec.scala` (#1891).
//!
//! `TestSubscriber` probes become `GraphSinkProbe`s that request one element at a time, and
//! `Flow.buffer` in front of a probe becomes a one-element `Detacher`. `alsoTo` is
//! `Broadcast(2, eagerCancel = true)` (`Flow.scala:3918-3940`).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{
    junction::{Broadcast, JunctionConfigError},
    Detacher, GraphDsl, StageRef,
  },
  stage::MaterializationEnv,
};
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

fn cancel(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(label.into(), None)
}

#[test]
fn broadcast_to_other_subscriber() {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  let bcast = b.add(Broadcast::<i32>::new(2, false).unwrap());
  let buf1 = b.add(Detacher::<i32>::new());
  let buf2 = b.add(Detacher::<i32>::new());
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  b.connect(source, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), buf1.inlet()).unwrap();
  b.connect(buf1.outlet(), c1).unwrap();
  b.connect(bcast.out(1), buf2.inlet()).unwrap();
  b.connect(buf2.outlet(), c2).unwrap();
  let mut kit = run(b, log);

  kit.request_downstream(c1.stage(), LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1)]);
  kit.request_downstream(c2.stage(), LIMIT);
  kit.request_downstream(c2.stage(), LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 1), next("c2", 2)]);
  kit.step_all();
  assert!(kit.last_events().is_empty(), "c1 and c2 expect no further message");
  kit.request_downstream(c1.stage(), LIMIT);
  kit.request_downstream(c1.stage(), LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 2), next("c1", 3), complete("c1")]);
  kit.request_downstream(c2.stage(), LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 3), complete("c2")]);
}

#[test]
fn work_with_one_way_broadcast() {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  let bcast = b.add(Broadcast::<i32>::new(1, false).unwrap());
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(source, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), sink).unwrap();
  let (interpreter, probe) =
    b.build(probe_mat).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log());
  kit.step_all();
  assert_eq!(probe.elements(), vec![1, 2, 3]);
  assert_eq!(probe.terminal(), Some(Ok(())));
}

fn n_way_broadcast(ways: usize) {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  let bcast = b.add(Broadcast::<i32>::new(ways, false).unwrap());
  b.connect(source, bcast.inlet()).unwrap();
  let shared_sink = StageRef::from(GraphSeqSink::<i32>::new());
  let empty = b.not_used();
  let mut mats = b.map(empty, |_| Vec::new()).unwrap();
  for index in 0..ways {
    let (inlet, mat) = b.add_mat::<GraphSeqSink<i32>>(shared_sink.clone());
    b.connect(bcast.out(index), inlet).unwrap();
    mats = b
      .combine(mats, mat, |mut acc, item| {
        acc.push(item);
        acc
      })
      .unwrap();
  }
  let (interpreter, probes) =
    b.build(mats).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log());
  kit.step_all();
  for probe in probes {
    assert_eq!(probe.elements(), vec![1, 2, 3]);
    assert_eq!(probe.terminal(), Some(Ok(())));
  }
}

#[test]
fn work_with_n_way_broadcast() {
  n_way_broadcast(5);
}

#[test]
fn work_with_22_way_broadcast() {
  n_way_broadcast(22);
}

fn two_way_with_vec_source(eager_cancel: bool) -> (GraphInterpreterSpecKit, usize, usize) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new([1, 2, 3]));
  let bcast = b.add(Broadcast::<i32>::new(2, eager_cancel).unwrap());
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  b.connect(source, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), c1).unwrap();
  b.connect(bcast.out(1), c2).unwrap();
  (run(b, log), c1.stage(), c2.stage())
}

#[test]
fn produce_to_other_even_though_downstream_cancels() {
  let (mut kit, c1, c2) = two_way_with_vec_source(false);
  kit.cancel_downstream(c1, None, LIMIT);
  for _ in 0..3 {
    kit.request_downstream(c2, LIMIT);
  }
  assert_eq!(*kit.last_events(), vec![next("c2", 1), next("c2", 2), next("c2", 3), complete("c2")]);
}

#[test]
fn produce_to_downstream_even_though_other_cancels() {
  let (mut kit, c1, c2) = two_way_with_vec_source(false);
  kit.cancel_downstream(c2, None, LIMIT);
  for _ in 0..3 {
    kit.request_downstream(c1, LIMIT);
  }
  assert_eq!(*kit.last_events(), vec![next("c1", 1), next("c1", 2), next("c1", 3), complete("c1")]);
}

fn two_way_with_probe_source(
  eager_cancel: bool,
  non_eager: &[usize],
) -> (GraphInterpreterSpecKit, usize, usize, usize) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphSourceProbe::<i32>::new("p1", log.clone()));
  let bcast = b.add(Broadcast::<i32>::with_non_eager_cancel_outputs(2, eager_cancel, non_eager).unwrap());
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  b.connect(source, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), c1).unwrap();
  b.connect(bcast.out(1), c2).unwrap();
  (run(b, log), source.stage(), c1.stage(), c2.stage())
}

#[test]
fn cancel_upstream_when_downstreams_cancel() {
  let (mut kit, p1, c1, c2) = two_way_with_probe_source(false, &[]);
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c2, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne("p1".into())]);
  kit.push_upstream(p1, 1, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 1), next("c2", 1)]);
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c2, LIMIT);
  kit.push_upstream(p1, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne("p1".into()), next("c1", 2), next("c2", 2)]);
  kit.cancel_downstream(c1, None, LIMIT);
  assert!(kit.last_events().is_empty(), "one running output keeps upstream open");
  kit.cancel_downstream(c2, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1")]);
}

#[test]
fn pass_along_early_cancellation() {
  let log = log();
  let mut inner = GraphDsl::new();
  let bcast = inner.add(Broadcast::<i32>::new(2, false).unwrap());
  let c1 = inner.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = inner.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  inner.connect(bcast.out(0), c1).unwrap();
  inner.connect(bcast.out(1), c2).unwrap();
  let root = inner.not_used();
  let sink = inner.build_partial(bcast.inlet(), root).expect("SinkShape(bcast.in)");

  let mut b = GraphDsl::new();
  let up = b.add(GraphSourceProbe::<i32>::new("up", log.clone()));
  let (inlet, sink_mat) = b.add_partial(&sink);
  b.discard(sink_mat).unwrap();
  b.connect(up, inlet).unwrap();
  let (c1, c2) = (c1.stage() + 1, c2.stage() + 1);
  let mut kit = run(b, log);
  kit.cancel_downstream(c1, None, LIMIT);
  kit.cancel_downstream(c2, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("up")]);
}

#[test]
fn also_to_must_broadcast() {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(1..=6));
  let also_to = b.add(Broadcast::<i32>::new(2, true).unwrap());
  let shared_sink = StageRef::from(GraphSeqSink::<i32>::new());
  let (side, side_mat) = b.add_mat::<GraphSeqSink<i32>>(shared_sink.clone());
  let (main, main_mat) = b.add_mat::<GraphSeqSink<i32>>(shared_sink);
  b.connect(source, also_to.inlet()).unwrap();
  b.connect(also_to.out(0), main).unwrap();
  b.connect(also_to.out(1), side).unwrap();
  let both = b.combine(side_mat, main_mat, |s, m| (s, m)).unwrap();
  let (interpreter, (side_probe, main_probe)) =
    b.build(both).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log());
  kit.step_all();
  assert_eq!(side_probe.elements(), vec![1, 2, 3, 4, 5, 6]);
  assert_eq!(main_probe.elements(), vec![1, 2, 3, 4, 5, 6]);
  assert_eq!(side_probe.terminal(), Some(Ok(())));
  assert_eq!(main_probe.terminal(), Some(Ok(())));
}

#[test]
fn cancel_if_also_to_side_branch_cancels() {
  let (mut kit, _p1, _main, side) = two_way_with_probe_source(true, &[]);
  kit.cancel_downstream(side, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1"), complete("c1")]);
}

#[test]
fn cancel_if_also_to_main_branch_cancels() {
  let (mut kit, _p1, main, _side) = two_way_with_probe_source(true, &[]);
  kit.cancel_downstream(main, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1"), complete("c2")]);
}

#[test]
fn continue_to_remaining_outputs_when_a_non_eager_output_cancels() {
  let (mut kit, publisher, main, side) = two_way_with_probe_source(true, &[1]);
  for value in 1..=2 {
    kit.request_downstream(main, LIMIT);
    kit.request_downstream(side, LIMIT);
    kit.push_upstream(publisher, value, LIMIT);
    assert_eq!(
      *kit.last_events(),
      vec![InterpreterTestEvent::RequestOne("p1".into()), next("c1", value), next("c2", value)]
    );
  }
  kit.cancel_downstream(side, None, LIMIT);
  assert!(kit.last_events().is_empty(), "a non-eager output does not tear the stage down");
  kit.request_downstream(main, LIMIT);
  kit.push_upstream(publisher, 3, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne("p1".into()), next("c1", 3)]);
  kit.complete_upstream(publisher, LIMIT);
  assert_eq!(*kit.last_events(), vec![complete("c1")]);
}

#[test]
fn reject_non_eager_cancel_outputs_when_eager_cancel_is_false() {
  let error = Broadcast::<i32>::with_non_eager_cancel_outputs(2, false, &[1]).err().expect("rejected");
  assert_eq!(error, JunctionConfigError::NonEagerOutputsRequireEagerCancel);
  assert!(error.to_string().contains("requires eagerCancel=true"));
}
