// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! 1:1 MBT replay of `crates/persistence/domain/specs/interface/persistence_effector_contract.qnt`
//! against `EffectorPhase`, plus negative controls. The replay lives here because the domain crate has
//! no dependencies.
//!
//! Each event step applies `EffectorPhase::on_event`, and an illegal event leaves the phase. Each
//! command step applies `EffectorPhase::on_command` with the commands stashed so far.

use fraktor_persistence_domain::effector::{CommandDecision, EffectorEvent, EffectorPhase};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "../domain/specs/interface/persistence_effector_contract.qnt";

/// The spec's `STASH_CAPACITY`.
const STASH_CAPACITY: u64 = 2;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Recovering,
  Ready,
  Persisting,
  Stopping,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Decision {
  NoCommand,
  Handle,
  Stash,
  Overflow,
  Discard,
}

impl From<Option<CommandDecision>> for Decision {
  fn from(value: Option<CommandDecision>) -> Self {
    match value {
      | None => Self::NoCommand,
      | Some(CommandDecision::Handle) => Self::Handle,
      | Some(CommandDecision::Stash) => Self::Stash,
      | Some(CommandDecision::Overflow) => Self::Overflow,
      | Some(CommandDecision::Discard) => Self::Discard,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Event {
  RecoveryCompleted,
  PersistStarted,
  PersistCompleted,
  StopRequested,
  Terminated,
}

impl From<Event> for EffectorEvent {
  fn from(value: Event) -> Self {
    match value {
      | Event::RecoveryCompleted => Self::RecoveryCompleted,
      | Event::PersistStarted => Self::PersistStarted,
      | Event::PersistCompleted => Self::PersistCompleted,
      | Event::StopRequested => Self::StopRequested,
      | Event::Terminated => Self::Terminated,
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observation {
  phase: Phase,
  before: Phase,
  stop_requested: bool,
  stashed: u64,
  decision: Decision,
  accepted: bool,
  stop_asked: bool,
  ever_stopped: bool,
}

/// The phase of the spec, and whether a stop waits for the work in flight.
const fn observe_phase(phase: EffectorPhase) -> (Phase, bool) {
  match phase {
    | EffectorPhase::Recovering { stop_requested } => (Phase::Recovering, stop_requested),
    | EffectorPhase::Ready => (Phase::Ready, false),
    | EffectorPhase::Persisting { stop_requested } => (Phase::Persisting, stop_requested),
    | EffectorPhase::Stopping => (Phase::Stopping, false),
    | EffectorPhase::Stopped => (Phase::Stopped, false),
  }
}

struct EffectorDriver {
  phase: EffectorPhase,
  before: EffectorPhase,
  stashed: u64,
  decision: Option<CommandDecision>,
  accepted: bool,
  stop_asked: bool,
  ever_stopped: bool,
}

impl EffectorDriver {
  const fn new() -> Self {
    Self {
      phase: EffectorPhase::INITIAL,
      before: EffectorPhase::INITIAL,
      stashed: 0,
      decision: None,
      accepted: true,
      stop_asked: false,
      ever_stopped: false,
    }
  }

  fn take_event(&mut self, event: EffectorEvent) {
    let next = self.phase.on_event(event);
    self.decision = None;
    self.accepted = next.is_some();
    self.stop_asked |= self.accepted && event == EffectorEvent::StopRequested;
    self.before = self.phase;
    self.phase = next.unwrap_or(self.phase);
    self.ever_stopped |= self.phase == EffectorPhase::Stopped;
  }

  fn take_command(&mut self) {
    let decision = self.phase.on_command(self.stashed, STASH_CAPACITY);
    if decision == CommandDecision::Stash {
      self.stashed += 1;
    }
    self.before = self.phase;
    self.decision = Some(decision);
  }
}

impl ReplayDriver for EffectorDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "TakeEvent" => self.take_event(pick::<Event>(step, "event").into()),
      | "TakeCommand" => self.take_command(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let (phase, stop_requested) = observe_phase(self.phase);
    Ok(Observation {
      phase,
      before: observe_phase(self.before).0,
      stop_requested,
      stashed: self.stashed,
      decision: self.decision.into(),
      accepted: self.accepted,
      stop_asked: self.stop_asked,
      ever_stopped: self.ever_stopped,
    })
  }
}

impl Driver for EffectorDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<EffectorDriver> for Observation {
  fn from_driver(driver: &EffectorDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_replays_the_runs() {
  let runs = [
    ("recoverThenPersistTest", 7),
    ("fullStashOverflowsTest", 4),
    ("stopDuringRecoveryTest", 6),
    ("stopDuringWriteTest", 6),
    ("stopWhileReadyTest", 4),
    ("illegalEventChangesNothingTest", 4),
    ("persistOutsideReadyIsRefusedTest", 8),
  ];
  replay_mbt(SPEC, &runs, EffectorDriver::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_rejects_each_broken_effector() {
  let cases = [
    ("mutantPersistWhileRecoveringTest", "step 1 TakeEvent.accepted: expected true, got false"),
    ("mutantPersistWhilePersistingTest", "step 3 TakeEvent.accepted: expected true, got false"),
    ("mutantPersistWhileStoppingTest", "step 3 TakeEvent.accepted: expected true, got false"),
    ("mutantCompletionDropsStopTest", r#"step 4 TakeEvent.phase: expected {"tag":"Ready"}, got {"tag":"Stopping"}"#),
    ("mutantStashWhileStoppingTest", r#"step 2 TakeCommand.decision: expected {"tag":"Stash"}, got {"tag":"Discard"}"#),
    ("mutantStoppedTakesEventTest", "step 4 TakeEvent.accepted: expected true, got false"),
    ("mutantOverflowStashesTest", r#"step 3 TakeCommand.decision: expected {"tag":"Stash"}, got {"tag":"Overflow"}"#),
  ];
  assert_rejects_run_mutants(SPEC, &cases, EffectorDriver::new);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = to_value(EffectorDriver::new().observe_state().unwrap()).unwrap();
  assert_eq!(observed.as_object().unwrap().len(), 8);
}
