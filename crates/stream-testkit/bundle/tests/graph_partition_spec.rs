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

//! Port of `stream-tests/.../scaladsl/GraphPartitionSpec.scala` (#1891).
//!
//! `TestSubscriber` probes become `GraphSinkProbe`s that request one element at a time, and
//! `Flow.buffer` in front of a probe becomes a one-element `Detacher`. `divertTo` is
//! `Partition(2, eagerCancel = true)` (`Flow.scala:3984-4000`). A throwing partitioner is a
//! partitioner returning `Err`.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    junction::{Merge, Partition},
    Detacher, GraphDsl, StageRef,
  },
  stage::MaterializationEnv,
  supervision::SupervisionDecider,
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

fn next(label: &str, value: impl ToString) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(label.into(), value.to_string())
}

fn next_str(label: &str, value: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(label.into(), format!("{value:?}"))
}

fn complete(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(label.into())
}

fn cancel(label: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(label.into(), None)
}

fn of(events: &[InterpreterTestEvent], label: &str) -> Vec<InterpreterTestEvent> {
  events
    .iter()
    .filter(|event| match event {
      | InterpreterTestEvent::OnNext(owner, _)
      | InterpreterTestEvent::OnComplete(owner)
      | InterpreterTestEvent::OnError(owner, _)
      | InterpreterTestEvent::RequestOne(owner)
      | InterpreterTestEvent::Cancel(owner, _)
      | InterpreterTestEvent::PreStart(owner)
      | InterpreterTestEvent::PostStop(owner) => owner == label,
    })
    .cloned()
    .collect()
}

fn three_way(elements: Vec<i32>, partition: Partition<i32>) -> [Vec<i32>; 3] {
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(elements));
  let partition = b.add(partition);
  b.connect(source, partition.inlet()).unwrap();
  let shared_sink = StageRef::from(GraphSeqSink::<i32>::new());
  let empty = b.not_used();
  let mut mats = b.map(empty, |_| Vec::new()).unwrap();
  for index in 0..3 {
    let (inlet, mat) = b.add_mat::<GraphSeqSink<i32>>(shared_sink.clone());
    b.connect(partition.out(index), inlet).unwrap();
    mats = b
      .combine(mats, mat, |mut acc, item| {
        acc.push(item);
        acc
      })
      .unwrap();
  }
  let (interpreter, sinks) =
    b.build(mats).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  GraphInterpreterSpecKit::from_interpreter(interpreter, log()).step_all();
  let mut results = sinks.iter().map(|sink| {
    let mut elements = sink.elements();
    elements.sort_unstable();
    elements
  });
  [results.next().unwrap(), results.next().unwrap(), results.next().unwrap()]
}

fn route(value: i32) -> Result<i64, StreamError> {
  match value {
    | g if g > 3 => Ok(0),
    | l if l < 3 => Ok(1),
    | _ => Err(StreamError::from_message("TE")),
  }
}

#[test]
fn partition_to_three_subscribers() {
  let partition = Partition::new(3, |value: &i32| match *value {
    | g if g > 3 => 0,
    | l if l < 3 => 1,
    | _ => 2,
  })
  .unwrap();
  assert_eq!(three_way(vec![1, 2, 3, 4, 5], partition), [vec![4, 5], vec![1, 2], vec![3]]);
}

fn two_way_strings(
  elements: Vec<&'static str>,
  partitioner: impl Fn(&&'static str) -> i64 + Send + Sync + 'static,
) -> (GraphInterpreterSpecKit, usize, usize) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(elements));
  let partition = b.add(Partition::new(2, partitioner).unwrap());
  let c1 = b.add(GraphSinkProbe::<&'static str>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<&'static str>::new("c2", log.clone()));
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), c1).unwrap();
  b.connect(partition.out(1), c2).unwrap();
  (run(b, log), c1.stage(), c2.stage())
}

#[test]
fn complete_stage_after_upstream_completes() {
  let (mut kit, c1, c2) =
    two_way_strings(vec!["this", "is", "just", "another", "test"], |s| if s.len() > 4 { 0 } else { 1 });
  kit.request_downstream(c1, LIMIT);
  for _ in 0..4 {
    kit.request_downstream(c2, LIMIT);
  }
  assert_eq!(
    *kit.last_events(),
    vec![
      next_str("c2", "this"),
      next_str("c2", "is"),
      next_str("c2", "just"),
      next_str("c1", "another"),
      next_str("c2", "test"),
      complete("c1"),
      complete("c2"),
    ]
  );
}

fn two_way_ints(elements: Vec<i32>, eager_cancel: bool) -> (GraphInterpreterSpecKit, usize, usize) {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(elements));
  let partition =
    b.add(Partition::new(2, |l: &i32| if *l < 6 { 0 } else { 1 }).unwrap().with_eager_cancel(eager_cancel));
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), c1).unwrap();
  b.connect(partition.out(1), c2).unwrap();
  (run(b, log), c1.stage(), c2.stage())
}

#[test]
fn remember_first_pull_even_though_first_element_targeted_another_out() {
  let (mut kit, c1, c2) = two_way_ints(vec![6, 3], false);
  kit.request_downstream(c1, LIMIT);
  assert!(kit.last_events().is_empty(), "6 waits for c2");
  kit.request_downstream(c2, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 6), next("c1", 3), complete("c1"), complete("c2")]);
}

fn buffered_probe_graph(eager_cancel: bool) -> (GraphInterpreterSpecKit, usize, usize, usize) {
  let log = log();
  let mut b = GraphDsl::new();
  let p1 = b.add(GraphSourceProbe::<i32>::new("p1", log.clone()));
  let partition =
    b.add(Partition::new(2, |l: &i32| if *l < 6 { 0 } else { 1 }).unwrap().with_eager_cancel(eager_cancel));
  let buf1 = b.add(Detacher::<i32>::new());
  let buf2 = b.add(Detacher::<i32>::new());
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let c2 = b.add(GraphSinkProbe::<i32>::new("c2", log.clone()));
  b.connect(p1, partition.inlet()).unwrap();
  b.connect(partition.out(0), buf1.inlet()).unwrap();
  b.connect(buf1.outlet(), c1).unwrap();
  b.connect(partition.out(1), buf2.inlet()).unwrap();
  b.connect(buf2.outlet(), c2).unwrap();
  (run(b, log), p1.stage(), c1.stage(), c2.stage())
}

#[test]
fn cancel_upstream_when_all_downstreams_cancel_if_eager_cancel_is_false() {
  let (mut kit, p1, c1, c2) = buffered_probe_graph(false);
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c2, LIMIT);
  kit.last_events();
  kit.push_upstream(p1, 1, LIMIT);
  kit.push_upstream(p1, 8, LIMIT);
  assert_eq!(
    *kit.last_events(),
    vec![
      next("c1", 1),
      InterpreterTestEvent::RequestOne("p1".into()),
      next("c2", 8),
      InterpreterTestEvent::RequestOne("p1".into())
    ]
  );
  kit.request_downstream(c1, LIMIT);
  kit.push_upstream(p1, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c1", 2), InterpreterTestEvent::RequestOne("p1".into())]);
  kit.cancel_downstream(c1, None, LIMIT);
  kit.request_downstream(c2, LIMIT);
  kit.push_upstream(p1, 9, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("c2", 9), InterpreterTestEvent::RequestOne("p1".into())]);
  kit.cancel_downstream(c2, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("p1")]);
}

#[test]
fn cancel_upstream_when_any_downstream_cancel_if_eager_cancel_is_true() {
  let (mut kit, p1, c1, c2) = buffered_probe_graph(true);
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c2, LIMIT);
  kit.push_upstream(p1, 1, LIMIT);
  kit.push_upstream(p1, 8, LIMIT);
  assert!(kit.last_events().contains(&next("c1", 1)));
  kit.cancel_downstream(c1, None, LIMIT);
  assert!(kit.last_events().contains(&cancel("p1")));
}

#[test]
fn handle_upstream_completes_and_downstream_cancel() {
  let (mut kit, c1, c2) = two_way_strings(vec!["a", "b", "c", "d"], |s| if *s == "a" || *s == "b" { 0 } else { 1 });
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c2, LIMIT);
  kit.request_downstream(c1, LIMIT);
  let events = kit.last_events();
  assert_eq!(of(&events, "c1"), vec![next_str("c1", "a"), next_str("c1", "b")]);
  assert_eq!(of(&events, "c2"), vec![next_str("c2", "c")]);
  kit.request_downstream(c1, LIMIT);
  kit.cancel_downstream(c2, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![complete("c1")]);
}

#[test]
fn handle_upstream_completes_and_downstream_pulls() {
  let (mut kit, c1, c2) = two_way_strings(vec!["a", "b", "c"], |s| if *s == "a" || *s == "b" { 0 } else { 1 });
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c1, LIMIT);
  kit.request_downstream(c1, LIMIT);
  assert_eq!(*kit.last_events(), vec![next_str("c1", "a"), next_str("c1", "b")]);
  kit.request_downstream(c2, LIMIT);
  let events = kit.last_events();
  assert_eq!(of(&events, "c1"), vec![complete("c1")]);
  assert_eq!(of(&events, "c2"), vec![next_str("c2", "c"), complete("c2")]);
}

#[test]
fn work_with_merge() {
  let input = [5, 2, 9, 1, 1, 1, 10];
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new(input));
  let partition = b.add(Partition::new(2, |l: &i32| if *l < 4 { 0 } else { 1 }).unwrap());
  let merge = b.add(Merge::<i32>::new(2, false).unwrap());
  let (sink, probe_mat) = b.add_mat(GraphSeqSink::<i32>::new());
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), merge.in_port(0)).unwrap();
  b.connect(partition.out(1), merge.in_port(1)).unwrap();
  b.connect(merge.outlet(), sink).unwrap();
  let (interpreter, probe) =
    b.build(probe_mat).expect("closed graph").materialize(&MaterializationEnv::empty()).expect("mat");
  GraphInterpreterSpecKit::from_interpreter(interpreter, log()).step_all();
  let mut result = probe.elements();
  result.sort_unstable();
  let mut expected = input.to_vec();
  expected.sort_unstable();
  assert_eq!(result, expected);
  assert_eq!(probe.terminal(), Some(Ok(())));
}

#[test]
fn stage_completion_is_waiting_for_pending_output() {
  let (mut kit, c1, c2) = two_way_ints(vec![6], false);
  kit.request_downstream(c1, LIMIT);
  assert!(kit.last_events().is_empty(), "6 waits for c2 and the stage stays open");
  kit.request_downstream(c2, LIMIT);
  let events = kit.last_events();
  assert_eq!(of(&events, "c1"), vec![complete("c1")]);
  assert_eq!(of(&events, "c2"), vec![next("c2", 6), complete("c2")]);
}

#[test]
fn must_fail_stage_if_partitioner_outcome_is_out_of_bound() {
  let log = log();
  let mut b = GraphDsl::new();
  let source = b.add(GraphVecSource::new([-3]));
  let partition = b.add(Partition::new(2, |l: &i32| if *l < 0 { -1 } else { 0 }).unwrap());
  let c1 = b.add(GraphSinkProbe::<i32>::new("c1", log.clone()));
  let ignore = b.add(GraphSeqSink::<i32>::new());
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), c1).unwrap();
  b.connect(partition.out(1), ignore).unwrap();
  let mut kit = run(b, log);
  kit.request_downstream(c1.stage(), LIMIT);
  let events = kit.last_events();
  let [InterpreterTestEvent::OnError(label, error)] = &events[..] else {
    panic!("expected a failure, got {events:?}");
  };
  assert_eq!(label, "c1");
  assert_eq!(error.to_string(), "partitioner must return an index in the range [0,1]. returned: [-1] for input [i32].");
}

#[test]
fn partition_to_three_subscribers_with_resume_supervision() {
  let partition = Partition::try_new(3, |value: &i32| route(*value))
    .unwrap()
    .with_supervision_decider(SupervisionDecider::resuming());
  assert_eq!(three_way(vec![1, 2, 3, 4, 5], partition), [vec![4, 5], vec![1, 2], vec![]]);
}

#[test]
fn partition_to_three_subscribers_with_restart_supervision() {
  let partition = Partition::try_new(3, |value: &i32| route(*value))
    .unwrap()
    .with_supervision_decider(SupervisionDecider::restarting());
  assert_eq!(three_way(vec![1, 2, 3, 4, 5], partition), [vec![4, 5], vec![1, 2], vec![]]);
}

#[test]
fn support_supervision_for_partition_out_of_bounds_exception() {
  let partition = Partition::new(3, |value: &i32| match *value {
    | g if g > 3 => 0,
    | l if l < 3 => 1,
    | _ => -1,
  })
  .unwrap()
  .with_supervision_decider(SupervisionDecider::resuming());
  assert_eq!(three_way(vec![1, 2, 3, 4, 5], partition), [vec![4, 5], vec![1, 2], vec![]]);
}

fn divert_to(source_label: Option<&str>, log: &Log) -> (GraphDsl, usize, usize, usize) {
  let mut b = GraphDsl::new();
  let source = match source_label {
    | Some(label) => b.add(GraphSourceProbe::<i32>::new(label, log.clone())),
    | None => b.add(GraphVecSource::new(1..=2)),
  };
  let divert =
    b.add(Partition::new(2, |value: &i32| if value % 2 != 0 { 1 } else { 0 }).unwrap().with_eager_cancel(true));
  let even = b.add(GraphSinkProbe::<i32>::new("even", log.clone()));
  let odd = b.add(GraphSinkProbe::<i32>::new("odd", log.clone()));
  b.connect(source, divert.inlet()).unwrap();
  b.connect(divert.out(0), even).unwrap();
  b.connect(divert.out(1), odd).unwrap();
  (b, source.stage(), even.stage(), odd.stage())
}

#[test]
fn divert_to_must_send_matching_elements_to_the_sink() {
  let log = log();
  let (b, _source, even, odd) = divert_to(None, &log);
  let mut kit = run(b, log);
  kit.request_downstream(even, LIMIT);
  assert!(kit.last_events().is_empty(), "1 waits for odd");
  kit.request_downstream(odd, LIMIT);
  assert_eq!(*kit.last_events(), vec![next("odd", 1), next("even", 2), complete("even"), complete("odd")]);
}

#[test]
fn divert_to_must_cancel_when_any_of_the_downstreams_cancel() {
  let log = log();
  let (b, publisher, even, odd) = divert_to(Some("pub"), &log);
  let mut kit = run(b, log);
  kit.request_downstream(even, LIMIT);
  kit.push_upstream(publisher, 2, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne("pub".into()), next("even", 2)]);
  kit.cancel_downstream(odd, None, LIMIT);
  assert_eq!(*kit.last_events(), vec![cancel("pub"), complete("even")]);
}
