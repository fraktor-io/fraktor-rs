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

//! Replays `specs/interface/switch_map_contract.qnt` on a running [`SwitchStage`] behind a `map` that
//! creates the inner sources. The main stream, the receiver and the inner sources do only what the spec
//! says, and what they see is read at their own ports.

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  operators::{switch_map::SwitchStage, MapStage},
};

use crate::{
  inner_sources::{Bench, Create, InnerSources, Main, Phase, PANICKING},
  mbt_support_test::{assert_rejects_run_mutants, replay_cached_runs, replay_mbt},
  port_user::Act,
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/switch_map_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("lastSubstreamCompletesStageTest", 9),
  ("waitingSourceCompletesTheStreamTest", 4),
  ("switchCancelsPreviousTest", 5),
  ("switchDropsTheWaitingElementTest", 6),
  ("emptySourceSwitchTest", 5),
  ("mainFailureCancelsSubstreamTest", 4),
  ("mapFailureCancelsSubstreamTest", 4),
  ("substreamFailureBubblesUpTest", 4),
  ("lateSubstreamFailureBubblesUpTest", 5),
  ("brokenSourceFailsTheStreamTest", 4),
  ("downstreamCancelCancelsSubstreamTest", 4),
  ("downstreamCancelReachesAHoldingSourceTest", 4),
  ("overtakenElementIsDroppedTest", 5),
  ("staleCompletionKeepsCurrentTest", 5),
  ("onlyAnEmptySourceTest", 2),
  ("emptySourceEndsTheStreamAtOnceTest", 4),
  ("emptySourceBetweenSourcesTest", 7),
  ("downstreamCancelBehindAnEmptySourceTest", 4),
  ("sourceMadeOfEmptyIsRunTest", 3),
];

/// Each defect of the spec with the first field in which the stage differs from it. The first four are
/// #3621: a source that waits for its element was not told that the stage had let it go. The last two are
/// #3641: the stage ran `Source.empty`, or it could leave out more than that one source.
const MUTANTS: &[(&str, &str)] = &[
  ("bugSwitchKeepsPreviousTest", "step 2 MainPush.open: expected 2, got 1"),
  ("bugFailWithoutCancelTest", "step 2 MainFail.asked: expected true, got false"),
  ("bugLeaveWithoutCancelTest", "step 2 DownstreamCancel.asked: expected true, got false"),
  ("bugMapFailureKeepsPreviousTest", "step 2 MapFails.asked: expected true, got false"),
  ("bugBrokenSourceIsIgnoredTest", r#"step 2 MainPushBroken.main: expected {"tag":"Open"}, got {"tag":"Cancelled"}"#),
  ("bugEmitStaleElementTest", "step 2 OvertakenElement.got: expected 1, got 0"),
  ("bugStaleFinishRemovesCurrentTest", "step 2 OvertakenFinish.asked: expected false, got true"),
  ("bugCompleteWithActiveSubstreamTest", "step 2 MainFinish.asked: expected false, got true"),
  ("bugNoRepullAfterSwitchTest", "step 1 MainPush.mainAsked: expected false, got true"),
  ("bugRunsTheEmptySourceTest", "step 2 MainPushEmptyLast.atOnce: expected false, got true"),
  ("bugLeavesOutASourceMadeOfEmptyTest", "step 2 MainPushMadeOfEmptyLast.atOnce: expected true, got false"),
];

fn switch_map(main: Source<u32>, create: Create) -> Source<u32> {
  main.via_stage(MapStage::try_new(create)).via_stage(SwitchStage::new())
}

fn on_this_thread() -> InnerSources {
  InnerSources::on_this_thread(switch_map)
}

fn on_threads() -> InnerSources {
  InnerSources::on_threads(switch_map)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_replays_the_runs() {
  replay_mbt(SPEC, RUNS, on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn switch_map_follows_the_cached_runs() {
  replay_cached_runs("switch_map_contract", RUNS, on_this_thread);
}

#[test]
fn switch_map_follows_the_cached_runs_on_threads() {
  replay_cached_runs("switch_map_contract", RUNS, on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_rejects_the_mutants_on_threads() {
  assert_rejects_run_mutants(SPEC, MUTANTS, on_threads);
}

/// A panic while the source is materialized ends the stream like an error, and the waiting source stops.
#[test]
fn a_panicking_source_fails_the_stage() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start(system, switch_map);
    bench.act("MainPush");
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
    let mut bench = Bench::start(system, switch_map);
    bench.act("MainPush");
    let sources = bench.sources.clone();
    drop(bench);
    assert_eq!(Arc::strong_count(&sources), 1, "the stream has let go of the function");
  }
}
