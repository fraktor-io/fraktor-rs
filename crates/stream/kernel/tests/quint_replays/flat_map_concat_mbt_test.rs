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

//! Replays `specs/interface/flat_map_concat_contract.qnt` across every public `flat_map_concat`,
//! `try_flat_map_concat`, and `flatten` wrapper on `Source`, `Flow`, and `PortOps` (through `FlattenInput`).

use std::{panic::panic_any, sync::Arc};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{GraphDsl, GraphFlow},
  operators::MapStage,
  traversal::NotUsed,
};

use crate::{
  inner_sources::{Bench, Create, InnerSources, Main, Phase, Wire, PANICKING},
  mbt_support_test::{assert_rejects_run_mutants, replay_cached_runs, replay_mbt},
  port_user::Act,
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/flat_map_concat_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("concatenatesTheSourcesTest", 12),
  ("elementWaitsForTheReceiverTest", 6),
  ("lastElementWaitsForTheReceiverTest", 7),
  ("lastElementCompletesTheStreamTest", 8),
  ("mainFailureCancelsTheSourceTest", 4),
  ("failedFunctionFailsTheStreamTest", 3),
  ("brokenSourceFailsTheStreamTest", 3),
  ("failedSourceFailsTheStreamTest", 4),
  ("failurePassesTheWaitingElementTest", 7),
  ("cancellationReachesTheSourceTest", 4),
  ("cancellationReachesAHoldingSourceTest", 6),
  ("earlyCancellationReachesTheMainStreamTest", 2),
  ("emptyMainStreamCompletesAtOnceTest", 2),
  ("onlyAnEmptySourceTest", 3),
];

/// Each defect of the spec with the first field in which the operator differs from it.
const MUTANTS: &[(&str, &str)] = &[
  ("bugFirstDemandIsLostTest", "step 1 DownstreamPull.mainAsked: expected false, got true"),
  ("bugAsksTheMainStreamForASecondSourceTest", "step 2 MainPush.mainAsked: expected true, got false"),
  ("bugDoesNotReadAheadTest", "step 3 SubPush.asked: expected false, got true"),
  ("bugStopsBehindTheFirstSourceTest", "step 3 SubFinish.mainAsked: expected false, got true"),
  ("bugLosesTheLastElementTest", "step 6 DownstreamPull.got: expected 1, got 2"),
  ("bugFailureWaitsBehindTheElementTest", r#"step 5 SubFail.main: expected {"tag":"Open"}, got {"tag":"Cancelled"}"#),
  ("bugCompletesWithAnOpenSourceTest", "step 3 MainFinish.asked: expected false, got true"),
  ("bugFailWithoutCancelTest", "step 3 MainFail.asked: expected true, got false"),
  ("bugLeaveWithoutCancelTest", "step 3 DownstreamCancel.asked: expected true, got false"),
  ("bugBrokenSourceIsIgnoredTest", r#"step 2 MainPushBroken.main: expected {"tag":"Open"}, got {"tag":"Cancelled"}"#),
  ("bugFailedFunctionIsIgnoredTest", r#"step 2 MapFails.main: expected {"tag":"Open"}, got {"tag":"Cancelled"}"#),
  ("bugEmptySourceTakesThePlaceTest", "step 2 MainPushEmpty.mainAsked: expected false, got true"),
  ("bugRunsTheEmptySourceTest", "step 2 MainPushEmptyLast.atOnce: expected false, got true"),
  (
    "bugMainFailureIsSubstitutedTest",
    r#"step 3 MainFail.reason: expected {"tag":"Substituted"}, got {"tag":"OfMain"}"#,
  ),
  (
    "bugFunctionFailureIsSubstitutedTest",
    r#"step 2 MapFails.reason: expected {"tag":"Substituted"}, got {"tag":"OfFunction"}"#,
  ),
  (
    "bugSourceFailureIsSubstitutedTest",
    r#"step 3 SubFail.reason: expected {"tag":"Substituted"}, got {"tag":"OfSource"}"#,
  ),
  (
    "bugMaterializationFailureIsSubstitutedTest",
    r#"step 2 MainPushBroken.reason: expected {"tag":"Substituted"}, got {"tag":"OfMaterialization"}"#,
  ),
];

/// A function that throws its error (`flatMapConcat(_ => throw testException)`, `FlowConcatAllSpec.scala:122`).
fn throwing(create: Create) -> impl Fn(u32) -> Source<u32> + Send + Sync + 'static {
  move |element| create(element).unwrap_or_else(|error| panic_any(error))
}

fn source_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.flat_map_concat(throwing(create)).to(sink)
}

fn source_try_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.try_flat_map_concat(create).to(sink)
}

fn source_flatten(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.via_stage(MapStage::try_new(create)).flatten().to(sink)
}

fn flow_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.via(Flow::from_function(|element: u32| element).flat_map_concat(throwing(create))).to(sink)
}

fn flow_try_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.via(Flow::from_function(|element: u32| element).try_flat_map_concat(create)).to(sink)
}

fn flow_flatten(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  main.via(Flow::from_graph(GraphFlow::from_flow_stage(MapStage::try_new(create))).flatten()).to(sink)
}

fn port_ops_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  let mut b = GraphDsl::new();
  let (outlet, main_mat) = main.graph().add_to(&mut b).expect("main joins the graph");
  let (inlet, sink_mat) = sink.graph().add_to(&mut b).expect("sink joins the graph");
  b.discard(main_mat).expect("discard main mat");
  b.discard(sink_mat).expect("discard sink mat");
  b.from(outlet).flat_map_concat(throwing(create)).and_then(|port| port.to(inlet)).expect("ports are wired");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph"))
}

fn port_ops_try_flat_map_concat(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  let mut b = GraphDsl::new();
  let (outlet, main_mat) = main.graph().add_to(&mut b).expect("main joins the graph");
  let (inlet, sink_mat) = sink.graph().add_to(&mut b).expect("sink joins the graph");
  b.discard(main_mat).expect("discard main mat");
  b.discard(sink_mat).expect("discard sink mat");
  b.from(outlet).try_flat_map_concat(create).and_then(|port| port.to(inlet)).expect("ports are wired");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph"))
}

fn port_ops_flatten(main: Source<u32>, sink: Sink<u32, NotUsed>, create: Create) -> RunnableGraph<NotUsed> {
  let mut b = GraphDsl::new();
  let (outlet, main_mat) = main.graph().add_to(&mut b).expect("main joins the graph");
  let (inlet, sink_mat) = sink.graph().add_to(&mut b).expect("sink joins the graph");
  let (map_shape, map_mat) = GraphFlow::from_flow_stage(MapStage::try_new(create)).add_to(&mut b).expect("map joins");
  b.discard(main_mat).expect("discard main mat");
  b.discard(sink_mat).expect("discard sink mat");
  b.discard(map_mat).expect("discard map mat");
  b.from(outlet)
    .via(&map_shape)
    .and_then(|port| port.flatten())
    .and_then(|port| port.to(inlet))
    .expect("ports are wired");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph"))
}

const WIRES: &[Wire] = &[
  source_flat_map_concat,
  source_try_flat_map_concat,
  source_flatten,
  flow_flat_map_concat,
  flow_try_flat_map_concat,
  flow_flatten,
  port_ops_flat_map_concat,
  port_ops_try_flat_map_concat,
  port_ops_flatten,
];

/// The function of the user returns its error in the one and throws it in the other.
const MUTANT_WIRES: &[Wire] = &[source_try_flat_map_concat, source_flat_map_concat];

fn on_this_thread(wire: Wire) -> InnerSources {
  InnerSources::wired_on_this_thread(wire)
}

fn on_threads(wire: Wire) -> InnerSources {
  InnerSources::wired_on_threads(wire)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_replays_the_runs() {
  for &wire in WIRES {
    replay_mbt(SPEC, RUNS, || on_this_thread(wire));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_replays_the_runs_on_threads() {
  for &wire in WIRES {
    replay_mbt(SPEC, RUNS, || on_threads(wire));
  }
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn flat_map_concat_follows_the_cached_runs() {
  for &wire in WIRES {
    replay_cached_runs("flat_map_concat_contract", RUNS, || on_this_thread(wire));
  }
}

#[test]
fn flat_map_concat_follows_the_cached_runs_on_threads() {
  for &wire in WIRES {
    replay_cached_runs("flat_map_concat_contract", RUNS, || on_threads(wire));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_rejects_the_mutants() {
  for &wire in MUTANT_WIRES {
    assert_rejects_run_mutants(SPEC, MUTANTS, || on_this_thread(wire));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_rejects_the_mutants_on_threads() {
  for &wire in MUTANT_WIRES {
    assert_rejects_run_mutants(SPEC, MUTANTS, || on_threads(wire));
  }
}

/// A panic while the source is materialized ends the stream like an error, and the main stream stops.
#[test]
fn a_panicking_source_fails_the_stage() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start_wired(system, source_try_flat_map_concat);
    bench.act("DownstreamPull");
    bench.main.act(Act::Give(PANICKING));
    bench.system.rest();
    let seen = bench.seen();
    assert_eq!((seen.phase, seen.main, seen.open), (Phase::Failed, Main::Cancelled, 0));
  }
}

/// The materializer shuts down while a source waits for its element, and the stream lets go of the source
/// and of the function that has created it.
#[test]
fn an_abrupt_end_releases_the_function() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start_wired(system, source_try_flat_map_concat);
    bench.act("DownstreamPull");
    bench.act("MainPush");
    let sources = bench.sources.clone();
    drop(bench);
    assert_eq!(Arc::strong_count(&sources), 1, "the stream has let go of the function");
  }
}
