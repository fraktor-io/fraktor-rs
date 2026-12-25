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

//! 1:1 real-path MBT replay of `persistence_recovery_and_journal_contract.qnt` against `PersistentActor`.

use std::{num::NonZeroU64, time::Duration};

use fraktor_persistence_domain::{
  effector::EffectorPhase,
  event_sourcing::{Recovery, RetentionCriteria},
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_kernel::replay::ReplayFailure;
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, WriterUuid},
  snapshot::{SnapshotError, SnapshotRecord},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver as QuintDriver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_recovery_and_journal_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  phase: String,
  recovery_none: bool,
  session_id: u64,
  batch_id: u64,
  snapshot_accepted: bool,
  journal_highest: u64,
  last_seq: u64,
  replay_from: u64,
  batches_read: u64,
  awaiting_ack: bool,
  stop_pending: bool,
  stale_accepted: bool,
  recovered_events: Vec<String>,
  stashed_count: u64,
  delivered_commands: Vec<String>,
  snapshot_recommended: bool,
  last_rejected_seqs: Vec<u64>,
  last_outcome: String,
}

#[derive(Default)]
struct Driver {
  actor: Option<PersistentActor<String>>,
  recovery_none: bool,
  batch_id: u64,
  snapshot_accepted: bool,
  replay_from: u64,
  /// The range of the batch that the actor has asked for.
  requested: (u64, u64),
  batches_read: u64,
  awaiting_ack: bool,
  stop_pending: bool,
  in_backoff: bool,
  incarnation: u64,
  recovered_events: Vec<String>,
  delivered_commands: Vec<String>,
  stale_accepted: bool,
  last_rejected_seqs: Vec<u64>,
  last_outcome: String,
}

fn new_driver() -> Driver {
  Driver { replay_from: 1, ..Driver::default() }
}

fn actor_mut(driver: &mut Driver) -> &mut PersistentActor<String> {
  driver.actor.as_mut().expect("actor must be started before lifecycle step")
}

fn phase_label(phase: EffectorPhase, in_backoff: bool) -> String {
  if in_backoff {
    return "backoff".into();
  }
  match phase {
    | EffectorPhase::Recovering { .. } => "recovering".into(),
    | EffectorPhase::Ready => "ready".into(),
    | EffectorPhase::Persisting { .. } => "persisting".into(),
    | EffectorPhase::Stopping => "stopping".into(),
    | EffectorPhase::Stopped => "stopped".into(),
  }
}

fn writer(incarnation: u64) -> WriterUuid {
  WriterUuid::new(format!("live-{incarnation}")).expect("not empty")
}

fn make_snapshot(seq: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: "p-1".into(),
    sequence_nr: seq,
    timestamp_millis: 10,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
  }
}

fn make_record(seq: u64, writer: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: "p-1".into(),
    sequence_nr: seq,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

fn observe(driver: &Driver) -> Observation {
  match driver.actor.as_ref() {
    | None => Observation {
      phase: "idle".into(),
      recovery_none: driver.recovery_none,
      session_id: 1,
      batch_id: driver.batch_id,
      snapshot_accepted: driver.snapshot_accepted,
      journal_highest: 0,
      last_seq: 0,
      replay_from: driver.replay_from,
      batches_read: driver.batches_read,
      awaiting_ack: driver.awaiting_ack,
      stop_pending: driver.stop_pending,
      stale_accepted: driver.stale_accepted,
      recovered_events: driver.recovered_events.clone(),
      stashed_count: 0,
      delivered_commands: driver.delivered_commands.clone(),
      snapshot_recommended: false,
      last_rejected_seqs: driver.last_rejected_seqs.clone(),
      last_outcome: driver.last_outcome.clone(),
    },
    | Some(actor) => Observation {
      phase: phase_label(actor.phase(), driver.in_backoff),
      recovery_none: driver.recovery_none,
      session_id: actor.session_id(),
      batch_id: driver.batch_id,
      snapshot_accepted: driver.snapshot_accepted,
      journal_highest: actor.journal_highest_sequence_nr(),
      last_seq: actor.last_sequence_nr(),
      replay_from: driver.replay_from,
      batches_read: driver.batches_read,
      awaiting_ack: driver.awaiting_ack,
      stop_pending: driver.stop_pending,
      stale_accepted: driver.stale_accepted,
      recovered_events: driver.recovered_events.clone(),
      stashed_count: actor.stashed_len() as u64,
      delivered_commands: driver.delivered_commands.clone(),
      snapshot_recommended: actor.snapshot_recommended(),
      last_rejected_seqs: driver.last_rejected_seqs.clone(),
      last_outcome: driver.last_outcome.clone(),
    },
  }
}

fn record_replay_outcomes(driver: &mut Driver, outcomes: &[PersistenceOutcome<String>]) -> String {
  let mut completed = false;
  let mut failed = false;
  for outcome in outcomes {
    match outcome {
      | PersistenceOutcome::RecoveredEvent(record) => {
        driver.recovered_events.push(format!("{}/{}", record.sequence_nr, record.writer_uuid));
      },
      | PersistenceOutcome::RecoveryCompleted { .. } => completed = true,
      | PersistenceOutcome::RecoveryFailed(_) => failed = true,
      | _ => {},
    }
  }
  driver.batches_read += 1;
  driver.awaiting_ack = !completed && !failed;
  if failed {
    "recoveryFailed".into()
  } else if completed {
    "recoveryCompleted".into()
  } else {
    "batchReceived".into()
  }
}

fn step_start(driver: &mut Driver, recovery_none: bool) -> String {
  let mut config = PersistenceConfig::new("p-1".into());
  config.recovery = if recovery_none { Recovery::None } else { Recovery::Default };
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  config.replay_page_size = 10;
  config.stash_capacity = Some(NonZeroU64::new(2).unwrap());
  let backoff = JournalFailureBackoff::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap();
  config.journal_failure_policy = JournalFailurePolicy::RestartWithBackoff(backoff);
  driver.incarnation = 1;
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer(1));
  let (outcomes, cmds) = actor.start();
  driver.recovery_none = recovery_none;
  let label = match (cmds.as_slice(), outcomes.as_slice()) {
    | ([PersistenceCommand::LoadSnapshot { batch_id, .. }], []) => {
      driver.batch_id = *batch_id;
      "loadSnapshot"
    },
    | ([PersistenceCommand::ReadHighestSequenceNr { batch_id, .. }], []) => {
      driver.batch_id = *batch_id;
      "readHighest"
    },
    | ([], [PersistenceOutcome::RecoveryCompleted { .. }]) => "recoveryCompleted",
    | _ => panic!("unexpected start result: outcomes={outcomes:?} cmds={cmds:?}"),
  };
  driver.actor = Some(actor);
  label.into()
}

fn step_snapshot_decision(driver: &mut Driver, seq: u64, accept: bool) -> String {
  let snap = make_snapshot(seq);
  let session = actor_mut(driver).session_id();
  let (outcomes, _cmds) = actor_mut(driver).on_snapshot_loaded(session, Ok(Some(snap)));
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotOffer(_)]));
  let cmds = actor_mut(driver).accept_snapshot(accept);
  let [PersistenceCommand::ReadHighestSequenceNr { batch_id, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {cmds:?}");
  };
  driver.batch_id = *batch_id;
  driver.snapshot_accepted = accept;
  driver.replay_from = if accept { seq + 1 } else { 1 };
  if accept {
    "snapshotAccepted".into()
  } else {
    "snapshotIgnored".into()
  }
}

fn step_receive_highest(driver: &mut Driver, highest: u64) -> String {
  let session = actor_mut(driver).session_id();
  let (outcomes, cmds) = actor_mut(driver).on_highest_sequence_nr(session, Ok(highest));
  if let Some(PersistenceCommand::ReplayPage { batch_id, from_sequence_nr, to_sequence_nr, .. }) = cmds.first() {
    driver.batch_id = *batch_id;
    driver.requested = (*from_sequence_nr, *to_sequence_nr);
    driver.replay_from = *from_sequence_nr;
    "replayStarted".into()
  } else if outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryCompleted { .. })) {
    "recoveryCompleted".into()
  } else {
    panic!("unexpected on_highest_sequence_nr result: outcomes={outcomes:?} cmds={cmds:?}");
  }
}

/// The events that the journal has in the range of the requested batch.
fn requested_events(driver: &Driver) -> Vec<JournalRecord> {
  let (from, to) = driver.requested;
  let stored = [(13, "writer-a"), (14, "writer-a"), (15, "writer-a"), (15, "writer-b")];
  let requested = stored.into_iter().filter(|(seq, _)| (from..=to).contains(seq));
  requested.map(|(seq, writer)| make_record(seq, writer)).collect()
}

fn step_replay_batch(driver: &mut Driver) -> String {
  let rows = requested_events(driver);
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let (outcomes, _cmds) = actor_mut(driver).on_replay_page(session, batch_id, Ok(rows));
  record_replay_outcomes(driver, &outcomes)
}

fn step_ack_replay_batch(driver: &mut Driver) -> String {
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let next = actor_mut(driver).ack_replay_batch(session, batch_id);
  if let Some(PersistenceCommand::ReplayPage { from_sequence_nr, to_sequence_nr, .. }) = next {
    driver.requested = (from_sequence_nr, to_sequence_nr);
    driver.awaiting_ack = false;
    "batchAcked".into()
  } else {
    "ackIgnored".into()
  }
}

fn step_batch_failure(driver: &mut Driver) -> String {
  let failure = ReplayFailure { prefix: requested_events(driver), cause: JournalError::IoFailure("disk error".into()) };
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let (outcomes, cmds) = actor_mut(driver).on_replay_page(session, batch_id, Err(failure));
  assert!(matches!(cmds.as_slice(), [PersistenceCommand::StopActor]));
  record_replay_outcomes(driver, &outcomes)
}

fn journal_error(cause: &str) -> JournalError {
  match cause {
    | "rejected" => JournalError::Rejected("invalid payload".into()),
    | "ioFailure" => JournalError::IoFailure("event too large".into()),
    | "invalidSequence" => JournalError::InvalidSequence { expected_min: 1, actual: 0 },
    | "serialization" => JournalError::Serialization("unknown type".into()),
    | "unavailable" => JournalError::Unavailable("tag index down".into()),
    | other => panic!("unknown cause {other}"),
  }
}

fn step_write_phase(driver: &mut Driver, step: &dyn StepView, name: &str) -> String {
  match name {
    | "PersistEmpty" => {
      let cmd = actor_mut(driver).persist(Vec::new()).expect("empty persist on ready actor must succeed");
      assert!(cmd.is_none(), "empty persist must emit no command, got {cmd:?}");
      "emptyPersistNoop".into()
    },
    | "StartPersist" | "StartPersistTwo" => {
      let records = if name == "StartPersistTwo" {
        vec![make_record(0, "writer-b"), make_record(0, "writer-b")]
      } else {
        vec![make_record(0, "writer-b")]
      };
      let cmd = actor_mut(driver).persist(records).unwrap().unwrap();
      let PersistenceCommand::WriteBatch { batch_id, .. } = cmd else {
        panic!("expected WriteBatch, got {cmd:?}");
      };
      driver.batch_id = batch_id;
      "persistStarted".into()
    },
    | "CommitWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let decisions = pick::<u8>(step, "decisions").into();
      let (outcomes, _cmds) = actor_mut(driver).on_write_result(session, batch_id, Ok(vec![Ok(()); decisions]));
      assert!(matches!(outcomes.first(), Some(PersistenceOutcome::Persisted { .. })));
      "persisted".into()
    },
    | "MiscountWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let decisions = pick::<u8>(step, "decisions").into();
      let (outcomes, cmds) = actor_mut(driver).on_write_result(session, batch_id, Ok(vec![Ok(()); decisions]));
      let failed = matches!(outcomes.first(), Some(PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }));
      driver.in_backoff = matches!(cmds.first(), Some(PersistenceCommand::ScheduleBackoff { .. }));
      if failed {
        "writeMiscount".into()
      } else {
        "persisted".into()
      }
    },
    | "RejectWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let cause = journal_error(&pick::<String>(step, "cause"));
      let (outcomes, _cmds) = actor_mut(driver).on_write_result(session, batch_id, Ok(vec![Err(cause)]));
      driver.last_rejected_seqs = outcomes
        .iter()
        .filter_map(|outcome| match outcome {
          | PersistenceOutcome::PersistRejected { sequence_nr, .. } => Some(*sequence_nr),
          | _ => None,
        })
        .collect();
      assert!(!driver.last_rejected_seqs.is_empty());
      "rejected".into()
    },
    | "TimeoutWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let (outcomes, cmds) = actor_mut(driver).on_timeout(session, batch_id);
      assert!(matches!(outcomes.first(), Some(PersistenceOutcome::PersistFailed { uncertain_commit: true, .. })));
      assert!(matches!(cmds.first(), Some(PersistenceCommand::ScheduleBackoff { .. })));
      driver.in_backoff = true;
      "writeTimeout".into()
    },
    | other => panic!("unexpected write action {other}"),
  }
}

fn step_backoff_elapsed(driver: &mut Driver) -> String {
  driver.incarnation += 1;
  let next_writer = writer(driver.incarnation);
  let (outcomes, cmds) = actor_mut(driver).restart(next_writer).expect("a pending restart");
  let label = match (cmds.as_slice(), outcomes.as_slice()) {
    | ([PersistenceCommand::LoadSnapshot { batch_id, .. }], []) => {
      driver.batch_id = *batch_id;
      "backoffLoadSnapshot"
    },
    | ([PersistenceCommand::ReadHighestSequenceNr { batch_id, .. }], []) => {
      driver.batch_id = *batch_id;
      "backoffReadHighest"
    },
    | ([], [PersistenceOutcome::RecoveryCompleted { .. }]) => "recoveryCompleted",
    | _ => panic!("unexpected backoff restart result: outcomes={outcomes:?} cmds={cmds:?}"),
  };
  driver.snapshot_accepted = false;
  driver.replay_from = 1;
  driver.batches_read = 0;
  driver.awaiting_ack = false;
  driver.stop_pending = false;
  driver.in_backoff = false;
  driver.recovered_events.clear();
  label.into()
}

fn step_command_and_stop(driver: &mut Driver, step: &dyn StepView) -> String {
  match step.action_taken() {
    | "StashCommand" => match actor_mut(driver).on_command(pick(step, "cmd")) {
      | PersistenceOutcome::CommandStashed => "commandStashed".into(),
      | PersistenceOutcome::CommandReady(_) => "commandReady".into(),
      | PersistenceOutcome::StashOverflow(_) => "stashOverflow".into(),
      | PersistenceOutcome::CommandDiscarded(_) => "commandDiscarded".into(),
      | other => panic!("unexpected on_command outcome {other:?}"),
    },
    | "PopStashed" => {
      if let Some(cmd) = actor_mut(driver).pop_stashed() {
        driver.delivered_commands.push(cmd);
        "commandPopped".into()
      } else {
        "stashEmpty".into()
      }
    },
    | "RequestStop" => {
      let _cmd = actor_mut(driver).request_stop();
      driver.stop_pending = true;
      "stopRequested".into()
    },
    | other => panic!("unexpected command action {other}"),
  }
}

fn apply_action(driver: &mut Driver, step: &dyn StepView) {
  driver.stale_accepted = false;
  let name = step.action_taken();
  driver.last_outcome = match name {
    | "Init" => "init".into(),
    | "Start" => step_start(driver, pick(step, "noneMode")),
    | "AcceptSnapshot" => step_snapshot_decision(driver, pick(step, "seq"), true),
    | "IgnoreSnapshot" => step_snapshot_decision(driver, 4, false),
    | "ReceiveHighest" => step_receive_highest(driver, pick(step, "h")),
    | "ReceiveReplayBatch" => step_replay_batch(driver),
    | "AckReplayBatch" => step_ack_replay_batch(driver),
    | "FailReplayBatch" => step_batch_failure(driver),
    | "StashCommand" | "PopStashed" | "RequestStop" => step_command_and_stop(driver, step),
    | "PersistEmpty" | "StartPersist" | "StartPersistTwo" | "CommitWrite" | "RejectWrite" | "TimeoutWrite"
    | "MiscountWrite" => step_write_phase(driver, step, name),
    | "BackoffElapsed" => step_backoff_elapsed(driver),
    | "SnapshotSavedOk" => {
      let seq: u64 = pick(step, "seq");
      let session = actor_mut(driver).session_id();
      let (outcomes, _cmds) = actor_mut(driver).on_snapshot_saved(session, seq, Ok(()), true);
      assert_eq!(outcomes, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: seq }]);
      "snapshotSaved".into()
    },
    | "SnapshotSavedFailed" => {
      let seq: u64 = pick(step, "seq");
      let session = actor_mut(driver).session_id();
      let (outcomes, cmds) =
        actor_mut(driver).on_snapshot_saved(session, seq, Err(SnapshotError::IoFailure("disk full".into())), true);
      assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotSaveFailed(_)]));
      assert!(cmds.is_empty());
      "snapshotSaveFailed".into()
    },
    | "StaleOrLateReply" => {
      let stale_session = actor_mut(driver).session_id().saturating_sub(1);
      let batch_id = driver.batch_id;
      let (outcomes, cmds) = actor_mut(driver).on_write_result(stale_session, batch_id, Ok(vec![Ok(())]));
      driver.stale_accepted = !outcomes.is_empty() || !cmds.is_empty();
      "staleIgnored".into()
    },
    | other => panic!("unexpected action {other}"),
  };
}

impl ReplayDriver for Driver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    apply_action(self, step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(observe(self))
  }
}

impl QuintDriver for Driver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Driver> for Observation {
  fn from_driver(driver: &Driver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actor_replays_all_runs() {
  let runs = [
    ("snapshotFourReplayTest", 9),
    ("snapshotEmptyJournalTest", 6),
    ("ignoredSnapshotRejectionTest", 9),
    ("rejectionOfAnyCauseTest", 13),
    ("journalAnswerSizeTest", 8),
    ("rejectionOfIoFailureTest", 6),
    ("emptyAnswerTest", 6),
    ("batchFailureTest", 5),
    ("lastBatchFailureTest", 7),
    ("timeoutLateCommitTest", 7),
    ("pendingStopDeferredTest", 5),
    ("backoffRestartRetryTest", 11),
    ("recoveryNoneBackoffTest", 9),
    ("backoffPreservesStashTest", 11),
    ("readyCommandWaitsBehindStashTest", 7),
    ("emptyPersistTest", 6),
    ("rejectTwoEventsTest", 5),
    ("overlappingSnapshotRecommendationTest", 14),
  ];
  replay_mbt(SPEC, &runs, new_driver);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actor_rejects_broken_traces() {
  let mutants: [Mutant<'_>; 15] = [
    Mutant {
      name: "BugStaleAccepted",
      run: "timeoutLateCommitTest",
      edits: &[(
        "staleAccepted' = false,
    bufferedEvents' = bufferedEvents,",
        "staleAccepted' = true,
    bufferedEvents' = bufferedEvents,",
      )],
      violates: ("staleNeverMutates", "staleOrLateReply"),
      diverges: "timeoutLateCommitTest step 6 StaleOrLateReply.staleAccepted: expected true, got false",
    },
    Mutant {
      name: "BugPendingStopResumes",
      run: "pendingStopDeferredTest",
      edits: &[(
        r#"phase' = if (skipReplay) (if (stopPending) "stopping" else "ready") else "recovering","#,
        r#"phase' = if (skipReplay) "ready" else "recovering","#,
      )],
      violates: ("pendingStopStopsOnDone", "receiveHighest"),
      diverges: r#"pendingStopDeferredTest step 4 ReceiveHighest.phase: expected "ready", got "stopping""#,
    },
    Mutant {
      name: "BugRejectionStopsActor",
      run: "ignoredSnapshotRejectionTest",
      edits: &[(
        r#"phase == "persisting",
    phase' = if (stopPending) "stopping" else "ready","#,
        r#"phase == "persisting",
    phase' = "stopped","#,
      )],
      violates: ("rejectionKeepsAlive", "rejectWrite"),
      diverges: r#"ignoredSnapshotRejectionTest step 8 RejectWrite.phase: expected "stopped", got "ready""#,
    },
    Mutant {
      name: "BugOtherCauseFailsWrite",
      run: "rejectionOfIoFailureTest",
      edits: &[(
        r#"phase == "persisting",
    phase' = if (stopPending) "stopping" else "ready","#,
        r#"phase == "persisting",
    phase' = if (cause != "rejected") "backoff" else if (stopPending) "stopping" else "ready","#,
      )],
      violates: ("rejectionKeepsAlive", "rejectWrite"),
      diverges: r#"rejectionOfIoFailureTest step 5 RejectWrite.phase: expected "backoff", got "ready""#,
    },
    Mutant {
      name: "BugReuseRejectedNumber",
      run: "rejectionOfAnyCauseTest",
      edits: &[(
        r#"lastSeq' = lastSeq + pendingWriteCount,
    usedSeq' = usedSeq,"#,
        r#"lastSeq' = lastSeq,
    usedSeq' = usedSeq,"#,
      )],
      violates: ("numberIsNotReused", "rejectWrite"),
      diverges: "rejectionOfAnyCauseTest step 5 RejectWrite.lastSeq: expected 0, got 1",
    },
    Mutant {
      name: "BugEmptyAnswerFailsWrite",
      run: "emptyAnswerTest",
      edits: &[(
        r#"val recommends = (nextSeq % 2 == 0 or (pendingWriteCount == 2 and (lastSeq + 1) % 2 == 0)) and not(retentionInProgress)
    all {
      phase' = if (stopPending) "stopping" else "ready","#,
        r#"val recommends = (nextSeq % 2 == 0 or (pendingWriteCount == 2 and (lastSeq + 1) % 2 == 0)) and not(retentionInProgress)
    all {
      phase' = if (decisions == 0) "backoff" else if (stopPending) "stopping" else "ready","#,
      )],
      violates: ("commitKeepsAlive", "commitWrite"),
      diverges: r#"emptyAnswerTest step 5 CommitWrite.phase: expected "backoff", got "ready""#,
    },
    Mutant {
      name: "BugWrongAnswerKeepsActor",
      run: "journalAnswerSizeTest",
      edits: &[(
        r#"lastAction' = MiscountWrite({ decisions: decisions }),
    phase == "persisting",
    phase' = "backoff","#,
        r#"lastAction' = MiscountWrite({ decisions: decisions }),
    phase == "persisting",
    phase' = "ready","#,
      )],
      violates: ("wrongAnswerFailsWrite", "miscountWrite"),
      diverges: r#"journalAnswerSizeTest step 7 MiscountWrite.phase: expected "ready", got "backoff""#,
    },
    Mutant {
      name: "BugDroppedFinalFlush",
      run: "snapshotFourReplayTest",
      edits: &[(
        "recoveredEvents' = if (last) recoveredEvents.concat(bufferedEvents).concat(added) else recoveredEvents,",
        "recoveredEvents' = recoveredEvents,",
      )],
      violates: ("flushedOnRecoveryComplete", "receiveReplayBatch"),
      diverges: r#"snapshotFourReplayTest step 6 ReceiveReplayBatch.recoveredEvents: expected [], got ["13/writer-a","14/writer-a","15/writer-b"]"#,
    },
    Mutant {
      name: "BugRecoveryNoneSkipsHighest",
      run: "recoveryNoneStartTest",
      edits: &[(
        r#"phase == "idle",
    phase' = "recovering","#,
        r#"phase == "idle",
    phase' = if (noneMode) "ready" else "recovering","#,
      )],
      violates: ("recoveryNoneReadsHighest", "start"),
      diverges: r#"recoveryNoneStartTest step 1 Start.phase: expected "ready", got "recovering""#,
    },
    Mutant {
      name: "BugBackoffClearsStash",
      run: "backoffStashRetainedTest",
      edits: &[(
        r#"stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = 0,
    lastSavedSnapshotSeq' = 0,
    snapshotRecommended' = false,
    lastOutcome' = if (recoveryNone) "backoffReadHighest" else "backoffLoadSnapshot","#,
        r#"stashedCommands' = [],
    stashedCount' = 0,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = 0,
    lastSavedSnapshotSeq' = 0,
    snapshotRecommended' = false,
    lastOutcome' = if (recoveryNone) "backoffReadHighest" else "backoffLoadSnapshot","#,
      )],
      violates: ("stashConserved", "backoffElapsed"),
      diverges: "backoffStashRetainedTest step 7 BackoffElapsed.stashedCount: expected 0, got 2",
    },
    Mutant {
      name: "BugOlderSnapshotClearsNewerRecommendation",
      run: "overlappingSnapshotRecommendationTest",
      edits: &[(
        "snapshotRecommended' = if (cleared) false else snapshotRecommended,",
        "snapshotRecommended' = false,",
      )],
      violates: ("snapshotRecommendationMatchesCoverage", "snapshotSavedOk"),
      diverges:
        "overlappingSnapshotRecommendationTest step 12 SnapshotSavedOk.snapshotRecommended: expected false, got true",
    },
    Mutant {
      name: "BugFailedSnapshotKeepsRecommendation",
      run: "overlappingSnapshotRecommendationTest",
      edits: &[(
        "snapshotRecommended' = if (ended) false else snapshotRecommended,",
        "snapshotRecommended' = snapshotRecommended,",
      )],
      violates: ("snapshotRecommendationMatchesCoverage", "snapshotSavedFailed"),
      diverges:
        "overlappingSnapshotRecommendationTest step 7 SnapshotSavedFailed.snapshotRecommended: expected true, got false",
    },
    Mutant {
      name: "BugReadyCommandJumpsStash",
      run: "readyCommandStashesBehindWaitingTest",
      edits: &[(
        r#"stashedCommands' = stashedCommands.append(cmd),
    stashedCount' = stashedCount + 1,
    totalStashed' = totalStashed + 1,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "commandStashed","#,
        r#"stashedCommands' = if (phase == "ready") stashedCommands else stashedCommands.append(cmd),
    stashedCount' = if (phase == "ready") stashedCount else stashedCount + 1,
    totalStashed' = totalStashed + 1,
    deliveredCommands' = if (phase == "ready") deliveredCommands.append(cmd) else deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = if (phase == "ready") "commandReady" else "commandStashed","#,
      )],
      violates: ("readyNeverJumpsStash", "stashCommand"),
      diverges: r#"readyCommandStashesBehindWaitingTest step 4 StashCommand.deliveredCommands: expected ["c2"], got []"#,
    },
    Mutant {
      name: "BugEmptyPersistEntersPersisting",
      run: "emptyPersistNoopTest",
      edits: &[(
        r#"lastAction' = PersistEmpty,
    phase == "ready",
    not(stopPending),
    phase' = "ready","#,
        r#"lastAction' = PersistEmpty,
    phase == "ready",
    not(stopPending),
    phase' = "persisting","#,
      )],
      violates: ("emptyPersistStaysReady", "persistEmpty"),
      diverges: r#"emptyPersistNoopTest step 3 PersistEmpty.phase: expected "persisting", got "ready""#,
    },
    Mutant {
      name: "BugRejectReportsOnlyFirstEvent",
      run: "rejectTwoEventsTest",
      edits: &[(
        "lastRejectedSeqs' = if (pendingWriteCount == 2) [lastSeq + 1, lastSeq + 2] else [lastSeq + 1],",
        "lastRejectedSeqs' = [lastSeq + 1],",
      )],
      violates: ("rejectionReportsEveryEvent", "rejectWrite"),
      diverges: "rejectTwoEventsTest step 4 RejectWrite.lastRejectedSeqs: expected [1], got [1,2]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, new_driver);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(observe(&new_driver())).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 18);
}

#[test]
#[should_panic(expected = "no run to replay")]
fn an_empty_list_of_runs_is_rejected() {
  replay_mbt(SPEC, &[], new_driver);
}

#[test]
#[should_panic(expected = "no mutant to reject")]
fn an_empty_list_of_mutants_is_rejected() {
  assert_rejects_mutants(SPEC, &[], new_driver);
}
