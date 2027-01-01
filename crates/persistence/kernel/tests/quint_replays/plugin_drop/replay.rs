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

//! Replays `specs/boundary/persistence_plugin_drop_boundary.qnt` against a real actor system whose
//! persistence plugins own values that all panic as they are dropped (#3974).

use std::{
  cell::{RefCell, RefMut},
  collections::BTreeSet,
};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{part::Part, stage::Stage};
use crate::mbt_support_test::{
  assert_rejects_cached_mutants, assert_rejects_mutants, replay_cached_runs, replay_mbt, run_mbt, Mutant, Walks,
};

const SPEC: &str = "specs/boundary/persistence_plugin_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("systemEndsLastTest", 6),
  ("setupEndsLastTest", 6),
  ("secondLookUpMakesNothingTest", 9),
  ("actorStopsTest", 5),
  ("nothingIsMadeTest", 4),
  ("setupIsUnusedTest", 2),
];

const WALKS: Walks<'_> = Walks { edits: &[], step: "pluginStep", count: 40, steps: 9 };

/// Each walk also has its first state.
const STATES_OF_WALKS: usize = WALKS.count * (WALKS.steps + 1);

/// What the drops, the log and the other system have shown so far. The fields have the names of the
/// model.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  gone: BTreeSet<Part>,
  cut_short: BTreeSet<Part>,
  errors: usize,
  others_run: bool,
}

impl Seen {
  fn of(mut stage: RefMut<'_, Stage>) -> Self {
    let others_run = stage.others_run();
    let notes = &stage.notes;
    let (gone, cut_short) = Part::ALL
      .into_iter()
      .filter(|part| notes.dropped(*part) > 0)
      .partition(|part| notes.dropped(*part) == part.count());
    Self { gone, cut_short, errors: notes.errors(), others_run }
  }
}

/// Gives the inputs of the model to the test's setup, to a system and to a persistent actor.
struct Plugins(RefCell<Stage>);

impl Default for Plugins {
  /// Every value panics as it goes, from the start.
  fn default() -> Self {
    let stage = Stage::new();
    stage.notes.arm(&Part::ALL);
    Self(RefCell::new(stage))
  }
}

impl ReplayDriver for Plugins {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let stage = self.0.get_mut();
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Start" => stage.start(),
      | "LookUpAdapters" => stage.look_up_adapters(),
      | "LookUpStores" => stage.look_up_stores(),
      | "StartPlugins" => stage.start_plugins(),
      | "RunActor" => stage.run_actor(),
      | "Release" => stage.release(),
      | "End" => stage.end(),
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(Seen::of(self.0.borrow_mut()))
  }
}

impl Driver for Plugins {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Plugins> for Seen {
  fn from_driver(driver: &Plugins) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugSecondPanicAborts",
    run: "systemEndsLastTest",
    edits: &[("{ ...s, gone: s.gone.union(parts) }", "{ ...s, gone: s.gone.union(parts), othersRun: parts.size() < 2 }")],
    violates: ("systemGoesOnNow", "release"),
    diverges: "systemEndsLastTest step 5 End.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugPanicLeavesTheRest",
    run: "setupIsUnusedTest",
    edits: &[("{ ...s, gone: s.gone.union(parts) }", "{ ...s, cutShort: s.cutShort.union(parts) }")],
    violates: ("everyValueGoesOnceNow", "release"),
    diverges: r#"setupIsUnusedTest step 1 Release.cutShort: expected [{"tag":"PluginFactories"},{"tag":"AdapterFactories"},{"tag":"Response"},{"tag":"StoreFactories"}], got []"#,
  },
  Mutant {
    name: "BugSystemTakesTheSetup",
    run: "setupEndsLastTest",
    edits: &[("if (s.handle == Held or s.system == Running) s else", "if (s.system != Ended and (s.handle == Held or s.system == Running)) s else")],
    violates: ("noValueGoesEarlyNow", "end"),
    diverges: r#"setupEndsLastTest step 4 End.gone: expected [{"tag":"PluginFactories"},{"tag":"AdapterFactories"},{"tag":"Adapters"},{"tag":"Response"},{"tag":"StoreFactories"},{"tag":"Stores"}], got [{"tag":"Adapters"},{"tag":"Stores"}]"#,
  },
  Mutant {
    name: "BugSetupTakesTheSystem",
    run: "systemEndsLastTest",
    edits: &[("if (s.handle == Held or s.system == Running) s else", "if (s.handle == Held) s else")],
    violates: ("noValueGoesEarlyNow", "release"),
    diverges: r#"systemEndsLastTest step 4 Release.gone: expected [{"tag":"PluginFactories"},{"tag":"AdapterFactories"},{"tag":"Response"},{"tag":"StoreFactories"}], got []"#,
  },
  Mutant {
    name: "BugStoresOutliveTheSystem",
    run: "setupEndsLastTest",
    edits: &[("s.made.intersect(OF_SYSTEM)))", "s.made.intersect(Set(Adapters))))")],
    violates: ("noValueStaysNow", "end"),
    diverges: r#"setupEndsLastTest step 4 End.gone: expected [{"tag":"Adapters"}], got [{"tag":"Adapters"},{"tag":"Stores"}]"#,
  },
  Mutant {
    name: "BugLookUpDropsAdapters",
    run: "secondLookUpMakesNothingTest",
    edits: &[("take(LookUpAdapters, { ...state, made: state.made.union(Set(Adapters)) }),", "take(LookUpAdapters, { ...state, made: state.made.union(Set(Adapters)), gone: state.gone.union(state.made.intersect(Set(Adapters))) }),")],
    violates: ("noValueGoesEarlyNow", "lookUpAdapters"),
    diverges: r#"secondLookUpMakesNothingTest step 3 LookUpAdapters.gone: expected [{"tag":"Adapters"}], got []"#,
  },
  Mutant {
    name: "BugActorLeavesItsResponse",
    run: "actorStopsTest",
    edits: &[("union(Set(Adapters, Member)), errors: state.errors + 1 }, Set(Member))),", "union(Set(Adapters, Member)), errors: state.errors + 1 }, Set())),")],
    violates: ("actorLeavesNothingNow", "runActor"),
    diverges: r#"actorStopsTest step 2 RunActor.gone: expected [], got [{"tag":"Member"}]"#,
  },
  Mutant {
    name: "BugPanicIsPublished",
    run: "nothingIsMadeTest",
    edits: &[("{ ...s, gone: s.gone.union(parts) }", "{ ...s, gone: s.gone.union(parts), errors: s.errors + parts.size() }")],
    violates: ("onlyBehaviorIsAnErrorNow", "release"),
    diverges: "nothingIsMadeTest step 3 Release.errors: expected 4, got 0",
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn plugin_drops_follow_the_model() {
  replay_mbt(SPEC, RUNS, Plugins::default);
  assert_eq!(run_mbt(SPEC, &WALKS, Plugins::default()), Ok(STATES_OF_WALKS));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn plugin_drops_reject_each_broken_model() {
  assert_rejects_mutants(SPEC, MUTANTS, Plugins::default);
}

#[test]
fn plugin_drops_follow_the_cached_runs() {
  replay_cached_runs(SPEC, &[RUNS, &[(WALKS.step, STATES_OF_WALKS)]].concat(), Plugins::default);
}

#[test]
fn plugin_drops_reject_each_cached_mutant() {
  assert_rejects_cached_mutants(SPEC, MUTANTS, Plugins::default);
}
