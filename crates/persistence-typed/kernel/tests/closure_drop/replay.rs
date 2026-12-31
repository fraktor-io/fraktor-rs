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

//! Replays `specs/boundary/effector_closure_drop_boundary.qnt` against real persistent actors whose
//! functions and adapters own values that all panic as they are dropped (#3949).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::stage::{Kind, Stage};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "specs/boundary/effector_closure_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: [(&str, usize); 8] = [
  ("eventEffectorStopsTest", 5),
  ("stateEffectorStopsTest", 5),
  ("eventBehaviorRestartsTest", 7),
  ("stateBehaviorRestartsTest", 6),
  ("eventEffectorIsSharedTest", 8),
  ("stateEffectorOutlivesActorsTest", 8),
  ("eventEffectorIsUnusedTest", 3),
  ("stateBehaviorIsUnusedTest", 3),
];

/// What the drops, the signals and the watchers have shown so far. The fields have the names of the
/// model.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  dropped: usize,
  left: usize,
  pre_restarts: usize,
  post_stops: usize,
  parent_told: usize,
  watcher_told: usize,
  errors: usize,
  others_run: bool,
}

impl Seen {
  const NOTHING: Self = Self {
    dropped: 0,
    left: 0,
    pre_restarts: 0,
    post_stops: 0,
    parent_told: 0,
    watcher_told: 0,
    errors: 0,
    others_run: true,
  };

  fn of(stage: &Stage) -> Self {
    let dropped = stage.notes.dropped();
    Self {
      dropped: dropped.len(),
      left: stage.kind().parts().iter().filter(|part| !dropped.contains(part)).count(),
      pre_restarts: stage.pre_restarts(),
      post_stops: stage.post_stops(),
      parent_told: stage.parent_told(),
      watcher_told: stage.watcher_told(),
      errors: stage.errors(),
      others_run: stage.others_run(),
    }
  }
}

/// Gives the inputs of the model to the test's handle, an actor and its parent.
#[derive(Default)]
struct Aggregate(Option<Stage>);

impl Aggregate {
  fn stage(&mut self) -> &mut Stage {
    self.0.as_mut().expect("the run has described the aggregate")
  }

  /// Every value panics as it goes, from the start.
  fn describe(&mut self, kind: Kind) {
    let stage = Stage::new(kind);
    stage.notes.arm(kind.parts());
    self.0 = Some(stage);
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
      | "Describe" => self.describe(pick(step, "kind")),
      | "Start" => self.stage().start(),
      | "Crash" => self.stage().fail(),
      | "Release" => self.stage().release(),
      | "Stop" => self.stage().stop(),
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

const MUTANTS: [Mutant<'static>; 9] = [
  Mutant {
    name: "BugSecondPanicAborts",
    run: "eventEffectorStopsTest",
    edits: &[(
      "{ ...s, dropped: s.dropped + s.left, left: 0 }",
      "{ ...s, othersRun: s.left < 2, dropped: s.dropped + s.left, left: 0 }",
    )],
    violates: ("systemGoesOnNow", "release"),
    diverges: "eventEffectorStopsTest step 4 Stop.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugPanicLeavesRest",
    run: "stateEffectorStopsTest",
    edits: &[("dropped: s.dropped + s.left, left: 0 }", "dropped: s.dropped + 1, left: s.left - 1 }")],
    violates: ("noValueStaysNow", "release"),
    diverges: "stateEffectorStopsTest step 4 Stop.dropped: expected 1, got 6",
  },
  Mutant {
    name: "BugValuesGoTwice",
    run: "stateBehaviorIsUnusedTest",
    edits: &[("dropped: s.dropped + s.left, left: 0 }", "dropped: s.dropped + 2 * s.left, left: 0 }")],
    violates: ("noValueGoesTwiceNow", "release"),
    diverges: "stateBehaviorIsUnusedTest step 2 Release.dropped: expected 12, got 6",
  },
  Mutant {
    name: "BugFirstOwnerDropsValues",
    run: "eventEffectorIsSharedTest",
    edits: &[("if (ownersOf(s) > 0) s else", "if (s.handle == Held or (s.running > 0 and s.stops == 0)) s else")],
    violates: ("noValueGoesEarlyNow", "release"),
    diverges: "eventEffectorIsSharedTest step 6 Stop.dropped: expected 9, got 0",
  },
  Mutant {
    name: "BugRestartDropsValues",
    run: "eventBehaviorRestartsTest",
    edits: &[(
      "preRestarts: s.preRestarts + 1 }",
      "preRestarts: s.preRestarts + 1, dropped: s.dropped + s.left, left: 0 }",
    )],
    violates: ("noValueGoesEarlyNow", "crash"),
    diverges: "eventBehaviorRestartsTest step 4 Crash.dropped: expected 9, got 0",
  },
  Mutant {
    name: "BugPanicHidesFailure",
    run: "stateBehaviorRestartsTest",
    edits: &[("preRestarts: s.preRestarts + 1 }", "preRestarts: s.preRestarts + (if (s.handle == Held) 1 else 0) }")],
    violates: ("everyFailureIsSeenNow", "crash"),
    diverges: "stateBehaviorRestartsTest step 4 Crash.preRestarts: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicSkipsPostStop",
    run: "stateBehaviorRestartsTest",
    edits: &[("postStops: s.postStops + 1,", "postStops: s.postStops + (if (s.handle == Held) 1 else 0),")],
    violates: ("postStopRunsOnceNow", "stop"),
    diverges: "stateBehaviorRestartsTest step 5 Stop.postStops: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicHidesEnd",
    run: "eventEffectorIsSharedTest",
    edits: &[("parentTold: s.parentTold + 1,", "parentTold: s.parentTold + (if (ownersOf(s) > 1) 1 else 0),")],
    violates: ("endIsToldNow", "stop"),
    diverges: "eventEffectorIsSharedTest step 7 Stop.parentTold: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicIsPublished",
    run: "eventEffectorIsUnusedTest",
    edits: &[(
      "dropped: s.dropped + s.left, left: 0 }",
      "dropped: s.dropped + s.left, errors: s.errors + 1, left: 0 }",
    )],
    violates: ("noPanicIsAnErrorNow", "release"),
    diverges: "eventEffectorIsUnusedTest step 2 Release.errors: expected 1, got 0",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_owners_of_a_description_follow_the_spec() {
  replay_mbt(SPEC, &RUNS, Aggregate::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_owners_of_a_description_reject_broken_specs() {
  assert_rejects_mutants(SPEC, &MUTANTS, Aggregate::default);
}

/// The registered traces, which need no Quint.
#[test]
fn the_owners_of_a_description_follow_the_cached_walks() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, Aggregate::default()), Ok(states), "{run}");
  }
}

#[test]
fn the_owners_of_a_description_reject_the_cached_broken_walks() {
  for Mutant { name, run, diverges, .. } in &MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), Aggregate::default());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}
