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

//! Port of `stream-tests/.../snapshot/MaterializerStateSpec.scala` (#1888, GAP-SAI-002 #1900, #2789).

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  graph_ops::{
    junction::{Concat, Merge, Partition},
    ClosedGraph, Detacher, GraphDsl, TypedFlow,
  },
  materializer::{InterpreterSnapshot, LogicSnapshot, MaterializerState, StreamMaterializer, SystemMaterializer},
  operators::MapStage,
  shape::Outlet,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSourceProbe, GraphVecSource};

fn started_system(name: &str) -> (ActorSystem, StreamMaterializer) {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  system.run_until_idle();
  (system, materializer)
}

fn resolve<F: Future + Unpin>(system: &mut ActorSystem, mut future: F) -> F::Output {
  system.run_until_idle();
  match Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("every stream actor is at rest and has answered"),
  }
}

/// The logics and the stopped logics of each interpreter that `materializer` runs, by stream.
fn snapshot(system: &mut ActorSystem, materializer: &StreamMaterializer) -> Vec<Vec<(usize, Vec<LogicSnapshot>)>> {
  let answer = MaterializerState::stream_snapshots(materializer).expect("a supervised materializer");
  let snapshots = resolve(system, answer).expect("all streams answer");
  let logics = |interpreter: &InterpreterSnapshot| match interpreter {
    | InterpreterSnapshot::Running { logics, stopped_logics, .. } => (logics.len(), stopped_logics.clone()),
    | InterpreterSnapshot::Uninitialized { .. } => panic!("an active interpreter is initialized"),
  };
  snapshots.iter().map(|stream| stream.active_interpreters().iter().map(logics).collect()).collect()
}

/// A source that neither emits nor completes (`Source.maybe` without its element).
fn maybe(builder: &mut GraphDsl) -> Outlet<String> {
  builder.add(GraphSourceProbe::<String>::new("maybe", Arc::new(Mutex::new(Vec::new()))))
}

fn four_operators() -> ClosedGraph<NotUsed> {
  let mut b = GraphDsl::new();
  let source = maybe(&mut b);
  let upper = b.add(TypedFlow::new(MapStage::new(|text: String| text.to_uppercase())));
  let length = b.add(TypedFlow::new(MapStage::new(|text: String| text.len())));
  let sink = b.add(GraphSeqSink::<usize>::new());
  b.connect(source, upper.inlet()).expect("source to upper");
  b.connect(upper.outlet(), length.inlet()).expect("upper to length");
  b.connect(length.outlet(), sink).expect("length to sink");
  b.build_closed().expect("closed graph")
}

#[test]
fn snapshot_a_running_stream() {
  let (mut system, materializer) = started_system("SnapshotRunning");
  materializer.materialize_graph(&four_operators()).expect("stream");

  assert_eq!(snapshot(&mut system, &materializer), vec![vec![(4, vec![])]], "one stream of all 4 operators");

  let answer = MaterializerState::stream_snapshots(&materializer).expect("a supervised materializer");
  let snapshots = resolve(&mut system, answer).expect("the stream answers");
  let supervisor = materializer.supervisor().expect("supervisor").actor_ref().path().to_string();
  assert!(snapshots[0].path().starts_with(&supervisor), "{} runs below {supervisor}", snapshots[0].path());
  assert!(snapshots[0].new_interpreters().is_empty());
}

#[test]
fn snapshot_a_running_stream_on_the_default_system_materializer() {
  let mut system = ActorSystem::new("SnapshotDefault", Arc::new(ChannelBoundary::new()));
  let extension = SystemMaterializer::get(&system);
  system.run_until_idle();
  extension.materializer().materialize_graph(&four_operators()).expect("stream");

  let answer = MaterializerState::stream_snapshots_of_system(&system).expect("the system materializer");
  let snapshots = resolve(&mut system, answer).expect("the stream answers");

  assert_eq!(snapshots.len(), 1);
  assert_eq!(snapshots[0].active_interpreters().len(), 1);
  assert_eq!(snapshot(&mut system, extension.materializer()), vec![vec![(4, vec![])]]);
}

#[test]
fn snapshot_a_stream_that_has_a_stopped_stage() {
  let (mut system, materializer) = started_system("SnapshotStoppedStage");
  let mut b = GraphDsl::new();
  let one = b.add(GraphVecSource::new([String::from("one")]));
  let detached = b.add(Detacher::<String>::new());
  let rest = maybe(&mut b);
  let concat = b.add(Concat::<String>::new(2).expect("two inputs"));
  let sink = b.add(GraphSeqSink::<String>::new());
  b.connect(one, detached.inlet()).expect("one to detached");
  b.connect(detached.outlet(), concat.in_port(0)).expect("detached to concat");
  b.connect(rest, concat.in_port(1)).expect("rest to concat");
  b.connect(concat.outlet(), sink).expect("concat to sink");
  materializer.materialize_graph(&b.build_closed().expect("closed graph")).expect("stream");

  let streams = snapshot(&mut system, &materializer);

  assert_eq!(streams.len(), 1);
  let (logics, stopped) = &streams[0][0];
  assert_eq!(*logics, 5);
  assert_eq!(
    stopped.iter().map(LogicSnapshot::index).collect::<Vec<_>>(),
    [0, 1],
    "the single source and its detacher"
  );
}

#[test]
fn snapshot_a_more_complicated_graph() {
  let (mut system, materializer) = started_system("SnapshotComplicated");
  assert!(snapshot(&mut system, &materializer).is_empty(), "before anything is running");

  let mut b = GraphDsl::new();
  let source = maybe(&mut b);
  let partition = b.add(
    Partition::new(4, |color: &String| match color.as_str() {
      | "green" => 0,
      | "red" => 1,
      | "blue" => 2,
      | _ => 3,
    })
    .expect("four outputs"),
  );
  let merge = b.add(Merge::<String>::new(4, false).expect("four inputs"));
  let discard = b.add_with_attributes(GraphSeqSink::<String>::new(), Attributes::async_boundary());
  let purple = b.add(GraphVecSource::new([String::from("purple")]));
  let upper = b.add_with_attributes(
    TypedFlow::new(MapStage::new(|color: String| color.to_uppercase())),
    Attributes::async_boundary(),
  );
  let sink = b.add(GraphSeqSink::<String>::new());
  b.connect(source, partition.inlet()).expect("source to partition");
  b.connect(partition.out(0), merge.in_port(0)).expect("green");
  b.connect(partition.out(1), upper.inlet()).expect("red to upper");
  b.connect(upper.outlet(), merge.in_port(1)).expect("upper to merge");
  b.connect(partition.out(2), merge.in_port(2)).expect("blue");
  b.connect(partition.out(3), discard).expect("the rest");
  b.connect(purple, merge.in_port(3)).expect("purple");
  b.connect(merge.outlet(), sink).expect("merge to sink");
  materializer.materialize_graph(&b.build_closed().expect("closed graph")).expect("stream");

  assert_eq!(snapshot(&mut system, &materializer).len(), 3, "each island is a stream actor of its own");

  materializer.shutdown();
  system.run_until_idle();
  assert!(resolve_after_shutdown(&mut system, &materializer), "a stopped materializer does not answer");
}

fn resolve_after_shutdown(system: &mut ActorSystem, materializer: &StreamMaterializer) -> bool {
  let answer = MaterializerState::stream_snapshots(materializer).expect("a supervised materializer");
  resolve(system, answer).is_err()
}

#[test]
fn a_materializer_without_a_supervisor_is_not_supported() {
  let refused = MaterializerState::stream_snapshots(&StreamMaterializer::defaults());

  let error = refused.expect_err("no actor runs the streams of this materializer");
  assert!(error.to_string().starts_with("IllegalArgumentException: Unsupported Materializer"), "{error}");
}
