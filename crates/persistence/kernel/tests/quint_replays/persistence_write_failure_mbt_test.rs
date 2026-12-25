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

//! Replays stopping, restarting, and late records after a failed write over `PersistentActor` (#2400).

use std::{num::NonZeroU32, time::Duration};

use fraktor_persistence_domain::{
  effector::EffectorPhase,
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy, PendingRestart},
};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor, RestartError,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, WriterUuid},
  snapshot::SnapshotRecord,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_write_failure_contract.qnt";
const ID: &str = "p1";

type Started = (Vec<PersistenceOutcome<u64>>, Vec<PersistenceCommand>);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Row {
  seq: u64,
  writer: u64,
  event: u8,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Commands {
  handled: Vec<u64>,
  unhandled: Vec<u64>,
  discarded: Vec<u64>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  phase: String,
  attempt: u32,
  delay: u64,
  last_seq: u64,
  outcome: String,
  recovered: Vec<Row>,
  commands: Commands,
}

/// Records in the order in which the journal stored them.
#[derive(Default)]
struct Journal {
  rows: Vec<JournalRecord>,
  unfinished: Vec<JournalRecord>,
  highest: u64,
  snapshot: u64,
}

impl Journal {
  fn store(&mut self, record: JournalRecord) {
    self.highest = self.highest.max(record.sequence_nr);
    self.rows.push(record);
  }

  fn page(&self, from: u64, to: u64) -> Vec<JournalRecord> {
    self.rows.iter().filter(|row| (from..=to).contains(&row.sequence_nr)).cloned().collect()
  }
}

#[derive(Default)]
struct Host {
  config: Option<PersistenceConfig>,
  actor: Option<PersistentActor<u64>>,
  journal: Journal,
  writers: u64,
  events: u8,
  writing: Option<(u64, u64, JournalRecord)>,
  commands: Commands,
  outcome: &'static str,
  recovered: Vec<Row>,
}

fn writer(number: u64) -> WriterUuid {
  WriterUuid::new(format!("w{number}")).expect("not empty")
}

fn event(payload: u8) -> JournalRecord {
  JournalRecord {
    persistence_id: ID.into(),
    sequence_nr: 0,
    payload: vec![payload],
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

fn row(record: &JournalRecord) -> Row {
  let writer = record.writer_uuid.strip_prefix('w').and_then(|number| number.parse().ok()).expect("a writer");
  Row { seq: record.sequence_nr, writer, event: record.payload[0] }
}

fn snapshot(sequence_nr: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: ID.into(),
    sequence_nr,
    timestamp_millis: 0,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
  }
}

/// Answers the storage commands of a recovery from `journal` until the actor is ready.
fn finish_recovery(actor: &mut PersistentActor<u64>, journal: &Journal, started: Started) -> Vec<Row> {
  let (mut outcomes, mut commands) = started;
  while let Some(command) = commands.pop() {
    let (answered, next) = match command {
      | PersistenceCommand::LoadSnapshot { session_id, .. } => {
        let stored = (journal.snapshot > 0).then(|| snapshot(journal.snapshot));
        let (offered, mut next) = actor.on_snapshot_loaded(session_id, Ok(stored));
        next.extend(actor.accept_snapshot(true));
        (offered, next)
      },
      | PersistenceCommand::ReadHighestSequenceNr { session_id, .. } => {
        actor.on_highest_sequence_nr(session_id, Ok(journal.highest))
      },
      | PersistenceCommand::ReplayPage { session_id, batch_id, from_sequence_nr, to_sequence_nr, .. } => {
        let page = journal.page(from_sequence_nr, to_sequence_nr);
        let (replayed, mut next) = actor.on_replay_page(session_id, batch_id, Ok(page));
        next.extend(actor.ack_replay_batch(session_id, batch_id));
        (replayed, next)
      },
      | other => panic!("unexpected command of a recovery: {other:?}"),
    };
    outcomes.extend(answered);
    commands.extend(next);
  }
  assert_eq!(actor.phase(), EffectorPhase::Ready, "the recovery finishes");
  let applied = outcomes.iter().filter_map(|outcome| match outcome {
    | PersistenceOutcome::RecoveredEvent(record) => Some(row(record)),
    | _ => None,
  });
  applied.collect()
}

fn config(policy: &str, max_restarts: u32) -> PersistenceConfig {
  let mut config = PersistenceConfig::new(ID.into());
  if policy == "default" {
    return config;
  }
  let backoff = JournalFailureBackoff::new(Duration::from_millis(2), Duration::from_millis(3)).expect("valid delays");
  let backoff = NonZeroU32::new(max_restarts).map_or(backoff, |max| backoff.with_max_restarts(max));
  config.journal_failure_policy = JournalFailurePolicy::RestartWithBackoff(backoff);
  config
}

impl Host {
  fn actor(&mut self) -> &mut PersistentActor<u64> {
    self.actor.as_mut().expect("a started actor")
  }

  fn next_writer(&mut self) -> WriterUuid {
    self.writers += 1;
    writer(self.writers)
  }

  fn create_actor(&mut self) -> &'static str {
    let config = self.config.clone().expect("a configuration");
    let mut actor = PersistentActor::new(config, self.next_writer());
    let started = actor.start();
    finish_recovery(&mut actor, &self.journal, started);
    self.actor = Some(actor);
    "recovered"
  }

  fn persist(&mut self) -> &'static str {
    self.events += 1;
    let events = vec![event(self.events)];
    let command = self.actor().persist(events).expect("a ready actor").expect("a write command");
    let PersistenceCommand::WriteBatch { session_id, batch_id, batches } = command else {
      panic!("expected WriteBatch, got {command:?}");
    };
    self.writing = Some((session_id, batch_id, batches[0].records()[0].clone()));
    "writing"
  }

  fn answer(&mut self, decision: Result<(), JournalError>) -> &'static str {
    let (session_id, batch_id, record) = self.writing.take().expect("a write");
    if decision.is_ok() {
      self.journal.store(record);
    }
    let (outcomes, _) = self.actor().on_write_result(session_id, batch_id, Ok(vec![decision]));
    match outcomes.as_slice() {
      | [PersistenceOutcome::Persisted { .. }] => "persisted",
      | [PersistenceOutcome::PersistRejected { .. }] => "rejected",
      | other => panic!("unexpected outcomes of a decision: {other:?}"),
    }
  }

  /// A lost record fails the call. The other two time out.
  fn fail_write(&mut self, record_is: &str) -> &'static str {
    let (session_id, batch_id, record) = self.writing.take().expect("a write");
    let (outcomes, commands) = match record_is {
      | "lost" => self.actor().on_write_result(session_id, batch_id, Err(JournalError::IoFailure("down".into()))),
      | "stored" | "late" => self.actor().on_timeout(session_id, batch_id),
      | other => panic!("unknown record {other}"),
    };
    if record_is == "stored" {
      self.journal.store(record);
    } else if record_is == "late" {
      self.journal.unfinished.push(record);
    }
    assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
    let expected = match self.actor().pending_restart() {
      | Some(PendingRestart { attempt, delay }) => PersistenceCommand::ScheduleBackoff { attempt, delay },
      | None => PersistenceCommand::StopActor,
    };
    assert_eq!(commands, [expected], "the command agrees with the pending restart");
    "failed"
  }

  fn restart(&mut self, new_writer: bool) -> &'static str {
    let writer = if new_writer { self.next_writer() } else { writer(self.writers) };
    match self.actor().restart(writer) {
      | Ok(started) => {
        let actor = self.actor.as_mut().expect("a started actor");
        finish_recovery(actor, &self.journal, started);
        "recovered"
      },
      | Err(RestartError::SameWriter) => "sameWriter",
      | Err(RestartError::NotPending) => "notPending",
    }
  }

  fn send_command(&mut self) -> &'static str {
    let sent = self.commands.handled.len()
      + self.commands.unhandled.len()
      + self.commands.discarded.len()
      + self.actor().stashed_len();
    let id = sent as u64 + 1;
    match self.actor().on_command(id) {
      | PersistenceOutcome::CommandReady(id) => self.commands.handled.push(id),
      | PersistenceOutcome::CommandDiscarded(id) => self.commands.discarded.push(id),
      | PersistenceOutcome::CommandStashed => {},
      | other => panic!("unexpected outcome of a command: {other:?}"),
    }
    "sent"
  }

  fn take_unhandled(&mut self) -> &'static str {
    let taken = self.actor().take_unhandled();
    let outcome = if taken.is_empty() { "nothing" } else { "taken" };
    self.commands.unhandled.extend(taken);
    outcome
  }

  fn recover(&mut self) -> &'static str {
    let mut reader = PersistentActor::new(PersistenceConfig::new(ID.into()), writer(u64::MAX));
    let started = reader.start();
    self.recovered = finish_recovery(&mut reader, &self.journal, started);
    "shown"
  }

  fn save_snapshot(&mut self, delete_events: bool) -> &'static str {
    let last = self.actor().last_sequence_nr();
    self.journal.snapshot = last;
    if delete_events {
      self.journal.rows.retain(|row| row.sequence_nr > last);
    }
    "snapshot"
  }

  fn observed_phase(&self) -> String {
    let Some(actor) = &self.actor else {
      return "none".into();
    };
    match actor.phase() {
      | EffectorPhase::Recovering { .. } => "recovering",
      | EffectorPhase::Ready => "ready",
      | EffectorPhase::Persisting { .. } => "persisting",
      | EffectorPhase::Stopping if actor.pending_restart().is_some() => "waiting",
      | EffectorPhase::Stopping => "stopping",
      | EffectorPhase::Stopped => "stopped",
    }
    .into()
  }
}

impl ReplayDriver for Host {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.outcome = match step.action_taken() {
      | "Init" => "init",
      | "Start" => {
        self.config = Some(config(&pick::<String>(step, "policy"), pick(step, "maxRestarts")));
        self.create_actor()
      },
      | "Persist" => self.persist(),
      | "Confirm" => self.answer(Ok(())),
      | "Reject" => self.answer(Err(JournalError::Serialization("unknown type".into()))),
      | "FailWrite" => self.fail_write(&pick::<String>(step, "record")),
      | "FinishLateWrite" => {
        let record = self.journal.unfinished.remove(0);
        self.journal.store(record);
        "late"
      },
      | "Restart" => self.restart(pick(step, "newWriter")),
      | "RequestStop" => {
        drop(self.actor().request_stop());
        "stopRequested"
      },
      | "ReplaceActor" => self.create_actor(),
      | "SaveSnapshot" => self.save_snapshot(pick(step, "deleteEvents")),
      | "SendCommand" => self.send_command(),
      | "Unstash" => {
        let command = self.actor().pop_stashed().expect("a stashed command");
        self.commands.handled.push(command);
        "unstashed"
      },
      | "TakeUnhandled" => self.take_unhandled(),
      | "Recover" => self.recover(),
      | other => panic!("unknown stimulus {other}"),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let actor = self.actor.as_ref();
    let pending = actor.and_then(PersistentActor::pending_restart);
    Ok(Observation {
      phase: self.observed_phase(),
      attempt: pending.map_or(0, |pending| pending.attempt),
      delay: pending.map_or(0, |pending| pending.delay.as_millis().try_into().expect("a short delay")),
      last_seq: actor.map_or(0, PersistentActor::last_sequence_nr),
      outcome: self.outcome.into(),
      recovered: self.recovered.clone(),
      commands: self.commands.clone(),
    })
  }
}

impl Driver for Host {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Host> for Observation {
  fn from_driver(host: &Host) -> QuintResult<Self> {
    host.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actor_follows_every_write_failure() {
  let runs = [
    ("defaultStopsTest", 13),
    ("failureStopsTest", 5),
    ("rejectionGoesOnTest", 4),
    ("successAllowsRestartTest", 9),
    ("rejectionKeepsActorTest", 10),
    ("restartWithLateWriteTest", 15),
    ("storedBeforeTimeoutTest", 8),
    ("restartLimitTest", 12),
    ("delayDoublesUpToMaximumTest", 10),
    ("stopWhileWaitingTest", 8),
    ("stopWhilePersistingTest", 8),
    ("stopWhenReadyTest", 7),
    ("lateFirstEventTest", 11),
    ("lateAfterSnapshotTest", 12),
    ("lateAfterDeletionTest", 12),
    ("lateFirstWriteOfRestartedActorTest", 16),
    ("lateAfterRecoveredLateWriteTest", 11),
  ];
  replay_mbt(SPEC, &runs, Host::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actor_rejects_broken_write_failures() {
  let mutants = [
    Mutant {
      name: "BugContinueAfterFailure",
      run: "failureStopsTest",
      edits: &[("else { ...a, phase: \"stopped\" }", "else { ...a, phase: \"ready\" }")],
      violates: ("failureEndsIncarnation", "failWrite"),
      diverges: r#"failureStopsTest step 4 FailWrite.phase: expected "ready", got "stopped""#,
    },
    Mutant {
      name: "BugRestartByDefault",
      run: "failureStopsTest",
      edits: &[("a.policy == \"restart\",", "a.policy != \"none\",")],
      violates: ("defaultStops", "failWrite"),
      diverges: r#"failureStopsTest step 4 FailWrite.attempt: expected 1, got 0"#,
    },
    Mutant {
      name: "BugRejectionStops",
      run: "rejectionGoesOnTest",
      edits: &[("become(Reject, { ...actor, phase: afterWrite(actor)", "become(Reject, { ...actor, phase: \"stopped\"")],
      violates: ("rejectionKeepsAlive", "reject"),
      diverges: r#"rejectionGoesOnTest step 3 Reject.phase: expected "stopped", got "ready""#,
    },
    Mutant {
      name: "BugHandleCommandsBeforeStopping",
      run: "defaultStopsTest",
      edits: &[(
        "become(FailWrite({ record: record }), afterFailure(actor), after, commands, \"failed\")",
        "become(FailWrite({ record: record }), afterFailure(actor), after, { ...commands, stash: [], handled: commands.handled.concat(commands.stash), handledWhile: actor.phase }, \"failed\")",
      )],
      violates: ("onlyReadyActorHandles", "failWrite"),
      diverges: r#"defaultStopsTest step 5 FailWrite.commands: expected {"discarded":[],"handled":[1,2],"unhandled":[]}, got {"discarded":[],"handled":[],"unhandled":[]}"#,
    },
    Mutant {
      name: "BugStopKeepsCommands",
      run: "stopWhenReadyTest",
      edits: &[("val stops = actor.phase == \"stopping\" or actor.phase == \"stopped\"", "val stops = actor.phase == \"stopped\"")],
      violates: ("stoppingHandsOverEverything", "takeUnhandled"),
      diverges: r#"stopWhenReadyTest step 6 TakeUnhandled.commands: expected {"discarded":[],"handled":[],"unhandled":[]}, got {"discarded":[],"handled":[],"unhandled":[1]}"#,
    },
    Mutant {
      name: "BugHandOverWhileWaiting",
      run: "stopWhileWaitingTest",
      edits: &[("val stops = actor.phase == \"stopping\"", "val stops = actor.phase == \"waiting\" or actor.phase == \"stopping\"")],
      violates: ("handoverOnlyWhenStopping", "takeUnhandled"),
      diverges: r#"stopWhileWaitingTest step 5 TakeUnhandled.commands: expected {"discarded":[],"handled":[],"unhandled":[1]}, got {"discarded":[],"handled":[],"unhandled":[]}"#,
    },
    Mutant {
      name: "BugReuseWriter",
      run: "restartWithLateWriteTest",
      edits: &[("writer: a.writer + 1,", "writer: 1,")],
      violates: ("writerAndNumberAreUnique", "confirm"),
      diverges: r#"restartWithLateWriteTest step 14 Recover.recovered: expected [{"event":1,"seq":1,"writer":1},{"event":3,"seq":2,"writer":1},{"event":2,"seq":2,"writer":1}], got [{"event":1,"seq":1,"writer":1},{"event":3,"seq":2,"writer":2}]"#,
    },
    Mutant {
      name: "BugOneRestartTooMany",
      run: "restartLimitTest",
      edits: &[("a.restarts < a.maxRestarts", "a.restarts <= a.maxRestarts")],
      violates: ("restartsWithinLimit", "failWrite"),
      diverges: r#"restartLimitTest step 11 FailWrite.attempt: expected 2, got 0"#,
    },
    Mutant {
      name: "BugDelayPassesMaximum",
      run: "delayDoublesUpToMaximumTest",
      edits: &[("else if (2 * a.delay > maxDelay) maxDelay", "else if (2 * a.delay > 2 * maxDelay) maxDelay")],
      violates: ("delayWithinBounds", "failWrite"),
      diverges: r#"delayDoublesUpToMaximumTest step 6 FailWrite.delay: expected 4, got 3"#,
    },
    Mutant {
      name: "BugDelayStopsBelowMaximum",
      run: "delayDoublesUpToMaximumTest",
      edits: &[("else if (2 * a.delay > maxDelay) maxDelay", "else if (2 * a.delay > maxDelay) a.delay")],
      violates: ("delayReachesMaximum", "failWrite"),
      diverges: r#"delayDoublesUpToMaximumTest step 6 FailWrite.delay: expected 2, got 3"#,
    },
    Mutant {
      name: "BugSuccessKeepsRestarts",
      run: "successAllowsRestartTest",
      edits: &[("restarts: 0, state: actor.state.append", "restarts: actor.restarts, state: actor.state.append")],
      violates: ("successResetsRestarts", "confirm"),
      diverges: r#"successAllowsRestartTest step 8 FailWrite.attempt: expected 0, got 1"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Host::default);
}
