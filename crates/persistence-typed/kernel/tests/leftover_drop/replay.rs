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

//! Replays `specs/boundary/persistent_leftover_drop_boundary.qnt` against real persistent actors whose
//! values all panic as they are dropped (#3933).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::stage::{Kind, Owner, Stage};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "specs/boundary/persistent_leftover_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: [(&str, usize); 12] = [
  ("eventRestartsAndStopsTest", 8),
  ("eventHandlerFailsTest", 8),
  ("eventStopsInWriteTest", 6),
  ("eventRestartsInWriteTest", 7),
  ("eventStopsInBackoffTest", 6),
  ("eventWriteFailsIntoBackoffTest", 7),
  ("stateRestartsAndStopsTest", 8),
  ("stateHandlerFailsTest", 8),
  ("stateStopsInWriteTest", 6),
  ("stateRestartsInWriteTest", 7),
  ("stateStopsInBackoffTest", 6),
  ("stateWriteFailsIntoBackoffTest", 7),
];

/// What the store, the drops, the signals and the watchers have shown so far. The fields have the
/// names of the model.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  dropped_commands: usize,
  dropped_writes: usize,
  dropped_tallies: usize,
  pre_restarts: usize,
  post_stops: usize,
  parent_told: usize,
  watcher_told: usize,
  errors: usize,
  asks_store: bool,
  others_run: bool,
}

impl Seen {
  const NOTHING: Self = Self {
    dropped_commands: 0,
    dropped_writes: 0,
    dropped_tallies: 0,
    pre_restarts: 0,
    post_stops: 0,
    parent_told: 0,
    watcher_told: 0,
    errors: 0,
    asks_store: false,
    others_run: true,
  };

  fn of(stage: &Stage) -> Self {
    Self {
      dropped_commands: stage.notes.dropped(Owner::Command),
      dropped_writes: stage.notes.dropped(Owner::Write),
      dropped_tallies: stage.notes.dropped(Owner::State),
      pre_restarts: stage.pre_restarts(),
      post_stops: stage.post_stops(),
      parent_told: stage.parent_told(),
      watcher_told: stage.watcher_told(),
      errors: stage.errors(),
      asks_store: stage.waits_for_store(),
      others_run: stage.others_run(),
    }
  }
}

/// Gives the inputs of the model to an actor, its parent and its store.
#[derive(Default)]
struct Aggregate(Option<Stage>);

impl Aggregate {
  fn stage(&self) -> &Stage {
    self.0.as_ref().expect("the run has started the actor")
  }

  /// The actor whose values panic from now on.
  fn armed(&self) -> &Stage {
    let stage = self.stage();
    stage.notes.arm();
    stage
  }
}

impl ItfReplayDriver for Aggregate {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "Init" => self.0 = None,
      | "Start" => self.0 = Some(Stage::new(pick::<Kind>(step, "kind"), pick(step, "keepsCommands"))),
      | "Keep" => self.stage().keep_command(),
      | "FailNext" => self.stage().crash_later(),
      | "BeginWrite" => self.stage().begin_write(),
      | "Answer" => self.armed().succeed(),
      | "FailStore" => self.armed().fail(),
      | "Stop" => self.armed().stop(),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(self.0.as_ref().map_or(Seen::NOTHING, Seen::of))
  }
}

impl Driver for Aggregate {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Aggregate {}

impl State<Aggregate> for Seen {
  fn from_driver(driver: &Aggregate) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

const MUTANTS: [Mutant<'static>; 10] = [
  Mutant {
    name: "BugSecondPanicAbortsRestart",
    run: "eventRestartsAndStopsTest",
    edits: &[("{ ...cleared, phase: Recovering,", "{ ...cleared, othersRun: s.waiting < 2, phase: Recovering,")],
    violates: ("systemGoesOnNow", "failStore"),
    diverges: "eventRestartsAndStopsTest step 4 FailStore.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugSecondPanicAbortsStop",
    run: "stateStopsInBackoffTest",
    edits: &[("parentTold: s.parentTold + 1,", "parentTold: if (s.waiting < 2) 1 else 0,")],
    violates: ("endIsToldNow", "stop"),
    diverges: "stateStopsInBackoffTest step 5 Stop.parentTold: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicLeavesRest",
    run: "stateRestartsAndStopsTest",
    edits: &[("s.droppedCommands + s.waiting }", "s.droppedCommands + (if (s.waiting > 0) 1 else 0) }")],
    violates: ("everyCommandGoesOnceNow", "stop"),
    diverges: "stateRestartsAndStopsTest step 4 FailStore.droppedCommands: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicSkipsPostStop",
    run: "eventStopsInWriteTest",
    edits: &[("(if (s.phase == BackingOff) 0 else 1)", "(if (s.phase == BackingOff or s.waiting > 0) 0 else 1)")],
    violates: ("postStopRunsOnceNow", "stop"),
    diverges: "eventStopsInWriteTest step 5 Stop.postStops: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicEndsRestart",
    run: "stateHandlerFailsTest",
    edits: &[(
      "{ ...cleared, phase: Recovering,",
      "{ ...cleared, watcherTold: if (s.waiting > 0) 1 else 0, phase: Recovering,",
    )],
    violates: ("endIsToldNow", "failStore"),
    diverges: "stateHandlerFailsTest step 5 Answer.watcherTold: expected 1, got 0",
  },
  Mutant {
    name: "BugBackoffDropsCommands",
    run: "eventStopsInBackoffTest",
    edits: &[("{ ...failed(s), phase: BackingOff,", "{ ...stashDropped(failed(s)), phase: BackingOff,")],
    violates: ("backoffKeepsCommandsNow", "failStore"),
    diverges: "eventStopsInBackoffTest step 4 FailStore.droppedCommands: expected 2, got 0",
  },
  Mutant {
    name: "BugPanicLeavesEvents",
    run: "eventRestartsInWriteTest",
    edits: &[("s.droppedWrites + valuesOfWrite(s.kind)", "s.droppedWrites + 1")],
    violates: ("everyWriteGoesWholeNow", "stop"),
    diverges: "eventRestartsInWriteTest step 5 FailStore.droppedWrites: expected 1, got 3",
  },
  Mutant {
    name: "BugPanicLeavesState",
    run: "stateWriteFailsIntoBackoffTest",
    edits: &[("s.droppedTallies + STATES_OF_WRITE", "s.droppedTallies + 1")],
    violates: ("bothStatesGoNow", "failStore"),
    diverges: "stateWriteFailsIntoBackoffTest step 5 FailStore.droppedTallies: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicIsPublished",
    run: "eventRestartsAndStopsTest",
    edits: &[("endedInBackoff: s.phase == BackingOff,", "endedInBackoff: s.phase == BackingOff, errors: s.waiting,")],
    violates: ("noPanicIsAnErrorNow", "stop"),
    diverges: "eventRestartsAndStopsTest step 7 Stop.errors: expected 2, got 0",
  },
  Mutant {
    name: "BugPanicHidesFailure",
    run: "stateRestartsInWriteTest",
    edits: &[("preRestarts: s.preRestarts + 1 }", "preRestarts: s.preRestarts + (if (s.waiting > 0) 0 else 1) }")],
    violates: ("everyFailureIsSeenNow", "failStore"),
    diverges: "stateRestartsInWriteTest step 5 FailStore.preRestarts: expected 0, got 1",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_ends_of_an_aggregate_follow_the_spec() {
  replay_mbt(SPEC, &RUNS, Aggregate::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_ends_of_an_aggregate_reject_broken_specs() {
  assert_rejects_mutants(SPEC, &MUTANTS, Aggregate::default);
}
