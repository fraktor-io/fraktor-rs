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

//! Replays `specs/interface/flat_map_concat_contract.qnt` on a running `flat_map_concat`, whose function
//! creates the inner sources.

use std::sync::Arc;

use fraktor_stream_kernel::kernel::dsl::Source;

use crate::{
  inner_sources::{Bench, Create, InnerSources, Main, Phase, PANICKING},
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
];

fn flat_map_concat(main: Source<u32>, create: Create) -> Source<u32> {
  main.try_flat_map_concat(create)
}

fn on_this_thread() -> InnerSources {
  InnerSources::on_this_thread(flat_map_concat)
}

fn on_threads() -> InnerSources {
  InnerSources::on_threads(flat_map_concat)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_replays_the_runs() {
  replay_mbt(SPEC, RUNS, on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn flat_map_concat_follows_the_cached_runs() {
  replay_cached_runs("flat_map_concat_contract", RUNS, on_this_thread);
}

#[test]
fn flat_map_concat_follows_the_cached_runs_on_threads() {
  replay_cached_runs("flat_map_concat_contract", RUNS, on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flat_map_concat_rejects_the_mutants_on_threads() {
  assert_rejects_run_mutants(SPEC, MUTANTS, on_threads);
}

/// A panic while the source is materialized ends the stream like an error, and the main stream stops.
#[test]
fn a_panicking_source_fails_the_stage() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start(system, flat_map_concat);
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
    let mut bench = Bench::start(system, flat_map_concat);
    bench.act("DownstreamPull");
    bench.act("MainPush");
    let sources = bench.sources.clone();
    drop(bench);
    assert_eq!(Arc::strong_count(&sources), 1, "the stream has let go of the function");
  }
}
