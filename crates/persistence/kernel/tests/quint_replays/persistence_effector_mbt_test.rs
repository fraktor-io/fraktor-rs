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
//! Each event step applies `EffectorPhase::on_event` with the commands that wait in the stash, and an
//! illegal event leaves the phase. Each command that arrives or leaves the stash goes through
//! `EffectorPhase::on_command`. `tools/actor-architecture` replays the stop runs of the contract on a
//! running event sourced actor.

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
  Draining,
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
  CommandHandled,
  StopRequested,
  Terminated,
}

impl From<Event> for EffectorEvent {
  fn from(value: Event) -> Self {
    match value {
      | Event::RecoveryCompleted => Self::RecoveryCompleted,
      | Event::PersistStarted => Self::PersistStarted,
      | Event::PersistCompleted => Self::PersistCompleted,
      | Event::CommandHandled => Self::CommandHandled,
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
  handling: bool,
  admitted: u64,
  replied: u64,
  decision: Decision,
  accepted: bool,
  stop_asked: bool,
  ever_stopped: bool,
}

/// The phase of the spec, and whether a stop waits for the work in flight or for the stash.
const fn observe_phase(phase: EffectorPhase) -> (Phase, bool) {
  match phase {
    | EffectorPhase::Recovering { stop_requested } => (Phase::Recovering, stop_requested),
    | EffectorPhase::Ready => (Phase::Ready, false),
    | EffectorPhase::Persisting { stop_requested } => (Phase::Persisting, stop_requested),
    | EffectorPhase::Draining => (Phase::Draining, true),
    | EffectorPhase::Stopping => (Phase::Stopping, false),
    | EffectorPhase::Stopped => (Phase::Stopped, false),
  }
}

/// How the effector of a driver finds its next phase.
type OnEvent = fn(EffectorPhase, EffectorEvent, u64) -> Option<EffectorPhase>;

/// An effector that stops after the write in flight, although commands wait in its stash.
fn stops_before_its_stash(phase: EffectorPhase, event: EffectorEvent, _: u64) -> Option<EffectorPhase> {
  phase.on_event(event, 0)
}

struct EffectorDriver {
  on_event: OnEvent,
  phase: EffectorPhase,
  before: EffectorPhase,
  stashed: u64,
  handling: bool,
  admitted: u64,
  replied: u64,
  decision: Option<CommandDecision>,
  accepted: bool,
  stop_asked: bool,
  ever_stopped: bool,
}

impl EffectorDriver {
  fn new() -> Self {
    Self::with(EffectorPhase::on_event)
  }

  const fn with(on_event: OnEvent) -> Self {
    Self {
      on_event,
      phase: EffectorPhase::INITIAL,
      before: EffectorPhase::INITIAL,
      stashed: 0,
      handling: false,
      admitted: 0,
      replied: 0,
      decision: None,
      accepted: true,
      stop_asked: false,
      ever_stopped: false,
    }
  }

  fn take_event(&mut self, event: EffectorEvent) {
    let next = (self.on_event)(self.phase, event, self.stashed);
    self.decision = None;
    self.accepted = next.is_some();
    self.stop_asked |= self.accepted && event == EffectorEvent::StopRequested;
    let replies = matches!(event, EffectorEvent::PersistCompleted | EffectorEvent::CommandHandled);
    if self.accepted && replies && self.handling {
      self.handling = false;
      self.replied += 1;
    }
    self.before = self.phase;
    self.phase = next.unwrap_or(self.phase);
    self.ever_stopped |= self.phase == EffectorPhase::Stopped;
  }

  fn take_command(&mut self) {
    let decision = self.phase.on_command(self.stashed, STASH_CAPACITY);
    self.stashed += u64::from(decision == CommandDecision::Stash);
    self.admitted += u64::from(matches!(decision, CommandDecision::Stash | CommandDecision::Handle));
    self.decide(decision);
  }

  fn unstash(&mut self) {
    let decision = self.phase.on_command(self.stashed, STASH_CAPACITY);
    self.stashed -= 1;
    self.decide(decision);
  }

  fn decide(&mut self, decision: CommandDecision) {
    self.handling |= decision == CommandDecision::Handle;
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
      | "Init" => *self = Self::with(self.on_event),
      | "TakeEvent" => self.take_event(pick::<Event>(step, "event").into()),
      | "TakeCommand" => self.take_command(),
      | "Unstash" => self.unstash(),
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
      handling: self.handling,
      admitted: self.admitted,
      replied: self.replied,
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
    ("recoverThenPersistTest", 10),
    ("fullStashOverflowsTest", 4),
    ("stopDuringRecoveryTest", 6),
    ("stopDuringWriteTest", 13),
    ("stopAfterReadOnlyCommandsTest", 9),
    ("stopWhileReadyTest", 4),
    ("illegalEventChangesNothingTest", 4),
    ("persistOutsideReadyIsRefusedTest", 9),
  ];
  replay_mbt(SPEC, &runs, EffectorDriver::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_rejects_each_broken_effector() {
  let cases = [
    ("mutantPersistWhileRecoveringTest", "step 1 TakeEvent.accepted: expected true, got false"),
    ("mutantPersistWhilePersistingTest", "step 4 TakeEvent.accepted: expected true, got false"),
    ("mutantPersistWhileStoppingTest", "step 3 TakeEvent.accepted: expected true, got false"),
    ("mutantStopSkipsTheStashTest", r#"step 7 TakeEvent.phase: expected {"tag":"Stopping"}, got {"tag":"Draining"}"#),
    ("mutantStopDropsTheStashTest", r#"step 7 TakeEvent.phase: expected {"tag":"Stopping"}, got {"tag":"Draining"}"#),
    (
      "mutantHandledCommandSkipsTheStashTest",
      r#"step 6 TakeEvent.phase: expected {"tag":"Stopping"}, got {"tag":"Draining"}"#,
    ),
    ("mutantCompletionDropsStopTest", r#"step 5 TakeEvent.phase: expected {"tag":"Ready"}, got {"tag":"Stopping"}"#),
    ("mutantStashWhileStoppingTest", "step 2 TakeCommand.admitted: expected 1, got 0"),
    ("mutantStoppedTakesEventTest", "step 4 TakeEvent.accepted: expected true, got false"),
    ("mutantOverflowStashesTest", "step 3 TakeCommand.admitted: expected 3, got 2"),
  ];
  assert_rejects_run_mutants(SPEC, &cases, EffectorDriver::new);
}

/// The contract rejects an effector that stops before the commands in its stash are handled.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_effector_rejects_an_early_stop() {
  let cases = [
    ("stopDuringWriteTest", r#"step 7 TakeEvent.phase: expected {"tag":"Draining"}, got {"tag":"Stopping"}"#),
    ("stopAfterReadOnlyCommandsTest", r#"step 4 TakeEvent.phase: expected {"tag":"Draining"}, got {"tag":"Stopping"}"#),
  ];
  assert_rejects_run_mutants(SPEC, &cases, || EffectorDriver::with(stops_before_its_stash));
}

#[test]
fn every_observed_field_is_compared() {
  let observed = to_value(EffectorDriver::new().observe_state().unwrap()).unwrap();
  assert_eq!(observed.as_object().unwrap().len(), 11);
}
