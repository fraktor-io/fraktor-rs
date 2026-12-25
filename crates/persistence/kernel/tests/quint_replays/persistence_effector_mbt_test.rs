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

//! 1:1 MBT replay of `crates/persistence/domain/specs/interface/persistence_effector_contract.qnt`
//! against `EffectorPhase` and `PersistenceMode`, plus negative controls. The
//! replay lives here because the domain crate has no dependencies.
//!
//! The effector runtime does not exist yet, so the replay drives
//! `EffectorPhase::on_event` and `on_command` themselves: each event step
//! applies `on_event` (an illegal event leaves the phase), each `command`
//! step applies `on_command` with the commands stashed so far, and the mode
//! the run starts in answers `writes_journal` and `retains_writes`.

use fraktor_persistence_domain::{
  effector::{CommandDecision, EffectorEvent, EffectorPhase},
  PersistenceMode,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "../domain/specs/interface/persistence_effector_contract.qnt";

/// The spec's `STASH_CAPACITY`.
const STASH_CAPACITY: u64 = 2;

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct View {
  phase: String,
  stop_requested: bool,
  stashed: u64,
  decision: String,
  accepted: bool,
  writes_journal: bool,
  retains_writes: bool,
}

struct Effector {
  phase: EffectorPhase,
  stashed: u64,
  decision: Option<CommandDecision>,
  accepted: bool,
  mode: PersistenceMode,
}

impl Effector {
  fn start(mode: PersistenceMode) -> Self {
    Self { phase: EffectorPhase::INITIAL, stashed: 0, decision: None, accepted: true, mode }
  }

  fn event(&mut self, event: EffectorEvent) {
    self.decision = None;
    match self.phase.on_event(event) {
      | Some(next) => {
        self.phase = next;
        self.accepted = true;
      },
      | None => self.accepted = false,
    }
  }

  fn command(&mut self) {
    let decision = self.phase.on_command(self.stashed, STASH_CAPACITY);
    if decision == CommandDecision::Stash {
      self.stashed += 1;
    }
    self.decision = Some(decision);
  }

  fn view(&self) -> View {
    let (phase, stop_requested) = match self.phase {
      | EffectorPhase::Recovering { stop_requested } => ("Recovering", stop_requested),
      | EffectorPhase::Ready => ("Ready", false),
      | EffectorPhase::Persisting { stop_requested } => ("Persisting", stop_requested),
      | EffectorPhase::Stopping => ("Stopping", false),
      | EffectorPhase::Stopped => ("Stopped", false),
    };
    View {
      phase: phase.to_string(),
      stop_requested,
      stashed: self.stashed,
      decision: self.decision.map_or_else(|| String::from("None"), |decision| format!("{decision:?}")),
      accepted: self.accepted,
      writes_journal: self.mode.writes_journal(),
      retains_writes: self.mode.retains_writes(),
    }
  }
}

/// The effector of the current run, which the run's first action starts.
#[derive(Default)]
struct Replayed(Option<Effector>);

impl ReplayDriver for Replayed {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Effector::start(match pick::<String>(step, "mode").as_str() {
        | "Persisted" => PersistenceMode::Persisted,
        | "Ephemeral" => PersistenceMode::Ephemeral,
        | "Deferred" => PersistenceMode::Deferred,
        | other => panic!("unknown mode {other}"),
      }));
      return Ok(());
    }
    let running = self.0.as_mut().expect("a run starts with an init action");
    match step.action_taken() {
      | "Event" => running.event(match pick::<String>(step, "event").as_str() {
        | "RecoveryCompleted" => EffectorEvent::RecoveryCompleted,
        | "PersistStarted" => EffectorEvent::PersistStarted,
        | "PersistCompleted" => EffectorEvent::PersistCompleted,
        | "StopRequested" => EffectorEvent::StopRequested,
        | "Terminated" => EffectorEvent::Terminated,
        | other => panic!("unknown event {other}"),
      }),
      | "Command" => running.command(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("a run starts with an init action").view())
  }
}

impl Driver for Replayed {
  type State = View;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replayed> for View {
  fn from_driver(driver: &Replayed) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_replays_the_runs() {
  let runs: [(&str, usize); 5] = [
    ("recoverThenPersistTest", 7),
    ("fullStashOverflowsTest", 4),
    ("stopDuringRecoveryTest", 6),
    ("stopDuringWriteTest", 6),
    ("illegalEventChangesNothingTest", 4),
  ];
  replay_mbt(SPEC, &runs, Replayed::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_rejects_each_broken_effector() {
  let mutants: [Mutant<'_>; 6] = [
    // A write that completes after a stop makes the broken effector ready again; the real one stops.
    Mutant {
      name: "BugCompletionDropsStop",
      run: "stopDuringWriteTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugCompletionDropsStop""#)],
      violates: ("stopIsNeverLost", "persistCompleted"),
      diverges: r#"stopDuringWriteTest step 4 Event.phase: expected "Ready", got "Stopping""#,
    },
    // The broken effector stashes a command after a stop; the real one discards it.
    Mutant {
      name: "BugStashWhileStopping",
      run: "stopDuringRecoveryTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugStashWhileStopping""#)],
      violates: ("stashIsBounded", "command"),
      diverges: r#"stopDuringRecoveryTest step 2 Command.decision: expected "Stash", got "Discard""#,
    },
    // The broken effector takes an event after it terminated.
    Mutant {
      name: "BugStoppedTakesEvents",
      run: "stopDuringRecoveryTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugStoppedTakesEvents""#)],
      violates: ("stoppedIsTerminal", "recoveryCompleted"),
      diverges: "stopDuringRecoveryTest step 5 Event.accepted: expected true, got false",
    },
    // The broken effector stashes a command beyond the stash's capacity.
    Mutant {
      name: "BugOverflowStashes",
      run: "fullStashOverflowsTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugOverflowStashes""#)],
      violates: ("stashIsBounded", "command"),
      diverges: r#"fullStashOverflowsTest step 3 Command.decision: expected "Stash", got "Overflow""#,
    },
    // The broken mode keeps the writes of `Deferred`.
    Mutant {
      name: "BugDeferredRetains",
      run: "stopDuringRecoveryTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugDeferredRetains""#)],
      violates: ("modeDecidesWhatIsKept", "init"),
      diverges: "stopDuringRecoveryTest step 0 Init.retainsWrites: expected true, got false",
    },
    // The broken mode writes the journal for `Ephemeral`.
    Mutant {
      name: "BugEphemeralWritesJournal",
      run: "fullStashOverflowsTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugEphemeralWritesJournal""#)],
      violates: ("modeDecidesWhatIsKept", "init"),
      diverges: "fullStashOverflowsTest step 0 Init.writesJournal: expected true, got false",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Replayed::default);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(Effector::start(PersistenceMode::Persisted).view()).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 7);
}
