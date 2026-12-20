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

//! 1:1 MBT replay of `crates/fraktor-persistence-domain/specs/persistence_effector.qnt`
//! against `EffectorPhase` and `PersistenceMode`, plus negative controls. The
//! fixtures hold one run per line of flat strings, integers and booleans, so a
//! small reader parses them without a JSON library, which this
//! dependency-free crate cannot use.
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

/// The spec's `STASH_CAPACITY`.
const STASH_CAPACITY: u64 = 2;

#[derive(Debug, PartialEq, Eq)]
struct View {
  phase: String,
  stop_requested: bool,
  stashed: u64,
  decision: String,
  accepted: bool,
  writes_journal: bool,
  retains_writes: bool,
}

struct Frame {
  action: String,
  view: View,
}

fn parse_traces(json: &str) -> Vec<(String, Vec<Frame>)> {
  let mut traces = Vec::new();
  for line in json.lines() {
    let trimmed = line.trim().trim_end_matches(',');
    let Some((name_part, frames_part)) = trimmed.split_once(":[") else {
      continue;
    };
    let body = frames_part.strip_suffix(']').expect("a trace line ends with ]");
    let frames = body.split("},{").map(parse_frame).collect();
    traces.push((name_part.trim_matches('"').to_string(), frames));
  }
  traces
}

fn parse_frame(entry: &str) -> Frame {
  let clean = entry.trim_start_matches('{').trim_end_matches('}');
  let mut frame = Frame {
    action: String::new(),
    view: View {
      phase: String::new(),
      stop_requested: false,
      stashed: 0,
      decision: String::new(),
      accepted: false,
      writes_journal: false,
      retains_writes: false,
    },
  };
  for field in clean.split(',') {
    let (key, value) = field.split_once(':').expect("a key:value pair");
    let text = value.trim_matches('"');
    match key.trim_matches('"') {
      | "action" => frame.action = text.to_string(),
      | "phase" => frame.view.phase = text.to_string(),
      | "stopRequested" => frame.view.stop_requested = value == "true",
      | "stashed" => frame.view.stashed = value.parse().expect("stashed is an integer"),
      | "decision" => frame.view.decision = text.to_string(),
      | "accepted" => frame.view.accepted = value == "true",
      | "writesJournal" => frame.view.writes_journal = value == "true",
      | "retainsWrites" => frame.view.retains_writes = value == "true",
      | other => panic!("unknown field {other}"),
    }
  }
  frame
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

/// Where a replay departs from the effector: the run, the step, its action,
/// what the run expects, and what the effector shows.
type Departure = (String, usize, String, View, View);

fn replay(json: &str) -> Result<(), Box<Departure>> {
  let traces = parse_traces(json);
  assert!(!traces.is_empty(), "the fixture holds a run");
  for (name, frames) in traces {
    let mut effector: Option<Effector> = None;
    for (index, frame) in frames.into_iter().enumerate() {
      let started = |mode| Some(Effector::start(mode));
      match frame.action.as_str() {
        | "initPersisted" => effector = started(PersistenceMode::Persisted),
        | "initEphemeral" => effector = started(PersistenceMode::Ephemeral),
        | "initDeferred" => effector = started(PersistenceMode::Deferred),
        | action => {
          let running = effector.as_mut().expect("a run starts with an init action");
          match action {
            | "recoveryCompleted" => running.event(EffectorEvent::RecoveryCompleted),
            | "persistStarted" => running.event(EffectorEvent::PersistStarted),
            | "persistCompleted" => running.event(EffectorEvent::PersistCompleted),
            | "requestStop" => running.event(EffectorEvent::StopRequested),
            | "terminate" => running.event(EffectorEvent::Terminated),
            | "command" => running.command(),
            | other => panic!("unknown action {other}"),
          }
        },
      }
      let actual = effector.as_ref().expect("a run starts with an init action").view();
      if actual != frame.view {
        return Err(Box::new((name, index, frame.action, frame.view, actual)));
      }
    }
  }
  Ok(())
}

fn departure(json: &str) -> Departure {
  *replay(json).expect_err("the effector rejects the broken run")
}

fn view(
  phase: &str,
  stop_requested: bool,
  stashed: u64,
  decision: &str,
  accepted: bool,
  writes_journal: bool,
  retains_writes: bool,
) -> View {
  View {
    phase: phase.to_string(),
    stop_requested,
    stashed,
    decision: decision.to_string(),
    accepted,
    writes_journal,
    retains_writes,
  }
}

#[test]
fn persistence_effector_replays_the_runs() {
  if let Err(departure) = replay(include_str!("persistence_effector_traces.json")) {
    let (run, step, action, expected, actual) = *departure;
    panic!("{run} departs at step {step} ({action}): expected {expected:?}, the effector shows {actual:?}");
  }
}

#[test]
fn persistence_effector_rejects_each_broken_effector() {
  let expected = [
    // A write that completes after a stop was requested makes the broken
    // effector ready again; the real one stops.
    (
      include_str!("persistence_effector_BugCompletionDropsStop_traces.json"),
      "stopDuringWriteTest",
      4,
      "persistCompleted",
      view("Ready", false, 0, "None", true, true, true),
      view("Stopping", false, 0, "None", true, true, true),
    ),
    // The broken effector stashes a command after a stop; the real one
    // discards it.
    (
      include_str!("persistence_effector_BugStashWhileStopping_traces.json"),
      "stopDuringRecoveryTest",
      2,
      "command",
      view("Recovering", true, 1, "Stash", true, false, false),
      view("Recovering", true, 0, "Discard", true, false, false),
    ),
    // The broken effector takes an event after it terminated.
    (
      include_str!("persistence_effector_BugStoppedTakesEvents_traces.json"),
      "stopDuringRecoveryTest",
      5,
      "recoveryCompleted",
      view("Ready", false, 0, "None", true, false, false),
      view("Stopped", false, 0, "None", false, false, false),
    ),
    // The broken effector stashes a command beyond the stash's capacity.
    (
      include_str!("persistence_effector_BugOverflowStashes_traces.json"),
      "fullStashOverflowsTest",
      3,
      "command",
      view("Recovering", false, 3, "Stash", true, false, true),
      view("Recovering", false, 2, "Overflow", true, false, true),
    ),
    // The broken mode keeps the writes of `Deferred`.
    (
      include_str!("persistence_effector_BugDeferredRetains_traces.json"),
      "stopDuringRecoveryTest",
      0,
      "initDeferred",
      view("Recovering", false, 0, "None", true, false, true),
      view("Recovering", false, 0, "None", true, false, false),
    ),
    // The broken mode writes the journal for `Ephemeral`.
    (
      include_str!("persistence_effector_BugEphemeralWritesJournal_traces.json"),
      "fullStashOverflowsTest",
      0,
      "initEphemeral",
      view("Recovering", false, 0, "None", true, true, true),
      view("Recovering", false, 0, "None", true, false, true),
    ),
  ];
  for (json, run, step, action, wanted, shown) in expected {
    assert_eq!(departure(json), (String::from(run), step, String::from(action), wanted, shown), "{run}");
  }
}
