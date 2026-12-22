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

//! 1:1 real-path MBT replay of `persistence_recovery_and_journal.qnt` against `PersistentActor`.

use std::collections::BTreeMap;

use fraktor_persistence_domain::{
  effector::EffectorPhase,
  event_sourcing::{Recovery, RetentionCriteria},
};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, ReplayFailure},
  snapshot::{SnapshotError, SnapshotRecord},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Frame {
  action: String,
  phase: String,
  recovery_none: bool,
  session_id: u64,
  batch_id: u64,
  snapshot_accepted: bool,
  journal_highest: u64,
  last_seq: u64,
  replay_from: u64,
  pages_read: u64,
  awaiting_ack: bool,
  stop_pending: bool,
  stale_accepted: bool,
  recovered_events: Vec<String>,
  stashed_count: u64,
  delivered_commands: Vec<String>,
  snapshot_recommended: bool,
  last_outcome: String,
}

#[derive(Default)]
struct Driver {
  actor: Option<PersistentActor<String>>,
  recovery_none: bool,
  batch_id: u64,
  snapshot_accepted: bool,
  replay_from: u64,
  pages_read: u64,
  awaiting_ack: bool,
  stop_pending: bool,
  in_backoff: bool,
  recovered_events: Vec<String>,
  delivered_commands: Vec<String>,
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

fn snapshot_frame(driver: &Driver, action: &str, stale_accepted: bool, last_outcome: String) -> Frame {
  match driver.actor.as_ref() {
    | None => Frame {
      action: action.into(),
      phase: "idle".into(),
      recovery_none: driver.recovery_none,
      session_id: 1,
      batch_id: driver.batch_id,
      snapshot_accepted: driver.snapshot_accepted,
      journal_highest: 0,
      last_seq: 0,
      replay_from: driver.replay_from,
      pages_read: driver.pages_read,
      awaiting_ack: driver.awaiting_ack,
      stop_pending: driver.stop_pending,
      stale_accepted,
      recovered_events: driver.recovered_events.clone(),
      stashed_count: 0,
      delivered_commands: driver.delivered_commands.clone(),
      snapshot_recommended: false,
      last_outcome,
    },
    | Some(actor) => Frame {
      action: action.into(),
      phase: phase_label(actor.phase(), driver.in_backoff),
      recovery_none: driver.recovery_none,
      session_id: actor.session_id(),
      batch_id: driver.batch_id,
      snapshot_accepted: driver.snapshot_accepted,
      journal_highest: actor.journal_highest_sequence_nr(),
      last_seq: actor.last_sequence_nr(),
      replay_from: driver.replay_from,
      pages_read: driver.pages_read,
      awaiting_ack: driver.awaiting_ack,
      stop_pending: driver.stop_pending,
      stale_accepted,
      recovered_events: driver.recovered_events.clone(),
      stashed_count: actor.stashed_len() as u64,
      delivered_commands: driver.delivered_commands.clone(),
      snapshot_recommended: actor.snapshot_recommended(),
      last_outcome,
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
  driver.pages_read += 1;
  driver.awaiting_ack = !completed && !failed;
  if failed {
    "recoveryFailed".into()
  } else if completed {
    "recoveryCompleted".into()
  } else {
    "pageReceived".into()
  }
}

fn step_start(driver: &mut Driver, recovery_none: bool) -> String {
  let mut config = PersistenceConfig::new("p-1".into(), "writer-b".into());
  config.recovery = if recovery_none { Recovery::None } else { Recovery::Default };
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  config.replay_page_size = 2;
  config.stash_capacity = 2;
  let mut actor: PersistentActor<String> = PersistentActor::new(config);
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
  if let Some(PersistenceCommand::ReplayPage { batch_id, from_sequence_nr, .. }) = cmds.first() {
    driver.batch_id = *batch_id;
    driver.replay_from = *from_sequence_nr;
    "replayStarted".into()
  } else if outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryCompleted { .. })) {
    "recoveryCompleted".into()
  } else {
    panic!("unexpected on_highest_sequence_nr result: outcomes={outcomes:?} cmds={cmds:?}");
  }
}

fn step_replay_page(driver: &mut Driver, rows: Vec<JournalRecord>) -> String {
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let (outcomes, _cmds) = actor_mut(driver).on_replay_page(session, batch_id, Ok(rows));
  record_replay_outcomes(driver, &outcomes)
}

fn step_ack_replay_batch(driver: &mut Driver) -> String {
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let next = actor_mut(driver).ack_replay_batch(session, batch_id);
  if matches!(next, Some(PersistenceCommand::ReplayPage { .. })) {
    driver.awaiting_ack = false;
    "batchAcked".into()
  } else {
    "ackIgnored".into()
  }
}

fn step_same_page_failure(driver: &mut Driver, prefix_seq: u64) -> String {
  let failure = ReplayFailure {
    prefix: vec![make_record(prefix_seq, "writer-a")],
    cause: JournalError::IoFailure("disk error".into()),
  };
  let session = actor_mut(driver).session_id();
  let batch_id = driver.batch_id;
  let (outcomes, cmds) = actor_mut(driver).on_replay_page(session, batch_id, Err(failure));
  assert!(matches!(cmds.as_slice(), [PersistenceCommand::StopActor]));
  record_replay_outcomes(driver, &outcomes)
}

fn step_write_phase(driver: &mut Driver, name: &str) -> String {
  match name {
    | "startPersist" => {
      let cmd = actor_mut(driver).persist(vec![make_record(0, "writer-b")]).unwrap();
      let PersistenceCommand::WriteBatch { batch_id, .. } = cmd else {
        panic!("expected WriteBatch, got {cmd:?}");
      };
      driver.batch_id = batch_id;
      "persistStarted".into()
    },
    | "commitWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let (outcomes, _cmds) = actor_mut(driver).on_write_result(session, batch_id, Ok(vec![Ok(())]));
      assert!(matches!(outcomes.first(), Some(PersistenceOutcome::Persisted { .. })));
      "persisted".into()
    },
    | "rejectWrite" => {
      let session = actor_mut(driver).session_id();
      let batch_id = driver.batch_id;
      let rejection = JournalError::Rejected("invalid payload".into());
      let (outcomes, _cmds) = actor_mut(driver).on_write_result(session, batch_id, Ok(vec![Err(rejection)]));
      assert!(matches!(outcomes.first(), Some(PersistenceOutcome::PersistRejected { .. })));
      "rejected".into()
    },
    | "timeoutWrite" => {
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
  let (outcomes, cmds) = actor_mut(driver).on_backoff_elapsed();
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
  driver.pages_read = 0;
  driver.awaiting_ack = false;
  driver.stop_pending = false;
  driver.in_backoff = false;
  driver.recovered_events.clear();
  label.into()
}

fn step_command_and_stop(driver: &mut Driver, name: &str, arg: &str) -> String {
  match name {
    | "stashCommand" => {
      let cmd = arg.trim().trim_matches('"');
      match actor_mut(driver).on_command(cmd.into()) {
        | PersistenceOutcome::CommandStashed => "commandStashed".into(),
        | PersistenceOutcome::CommandReady(_) => "commandReady".into(),
        | PersistenceOutcome::StashOverflow(_) => "stashOverflow".into(),
        | PersistenceOutcome::CommandDiscarded(_) => "commandDiscarded".into(),
        | other => panic!("unexpected on_command outcome {other:?}"),
      }
    },
    | "popStashed" => {
      if let Some(cmd) = actor_mut(driver).pop_stashed() {
        driver.delivered_commands.push(cmd);
        "commandPopped".into()
      } else {
        "stashEmpty".into()
      }
    },
    | "requestStop" => {
      let _cmd = actor_mut(driver).request_stop();
      driver.stop_pending = true;
      "stopRequested".into()
    },
    | other => panic!("unexpected command action {other}"),
  }
}

fn apply_action(driver: &mut Driver, action: &str) -> Frame {
  let mut stale_accepted = false;
  let (name, arg) = match action.split_once('(') {
    | Some((n, rest)) => (n, rest.trim_end_matches(')')),
    | None => (action, ""),
  };
  let last_outcome = match name {
    | "init" => "init".into(),
    | "start" => step_start(driver, arg.trim().parse().unwrap()),
    | "acceptSnapshot" => step_snapshot_decision(driver, arg.trim().parse().unwrap(), true),
    | "ignoreSnapshot" => step_snapshot_decision(driver, 4, false),
    | "receiveHighest" => step_receive_highest(driver, arg.trim().parse().unwrap()),
    | "receiveReplayPage" => {
      let page: u64 = arg.trim().parse().unwrap();
      let rows = match page {
        | 1 => vec![make_record(13, "writer-a"), make_record(14, "writer-a")],
        | 2 => vec![make_record(15, "writer-a"), make_record(15, "writer-b")],
        | other => panic!("unexpected replay page {other}"),
      };
      step_replay_page(driver, rows)
    },
    | "finishReplayPage" => step_replay_page(driver, Vec::new()),
    | "ackReplayBatch" => step_ack_replay_batch(driver),
    | "samePageFailure" => step_same_page_failure(driver, arg.trim().parse().unwrap()),
    | "stashCommand" | "popStashed" | "requestStop" => step_command_and_stop(driver, name, arg),
    | "startPersist" | "commitWrite" | "rejectWrite" | "timeoutWrite" => step_write_phase(driver, name),
    | "backoffElapsed" => step_backoff_elapsed(driver),
    | "snapshotSavedOk" => {
      let seq: u64 = arg.trim().parse().unwrap();
      let session = actor_mut(driver).session_id();
      let (outcomes, _cmds) = actor_mut(driver).on_snapshot_saved(session, seq, Ok(()), true);
      assert_eq!(outcomes, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: seq }]);
      "snapshotSaved".into()
    },
    | "snapshotSavedFailed" => {
      let seq: u64 = arg.trim().parse().unwrap();
      let session = actor_mut(driver).session_id();
      let (outcomes, cmds) =
        actor_mut(driver).on_snapshot_saved(session, seq, Err(SnapshotError::IoFailure("disk full".into())), true);
      assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotSaveFailed(_)]));
      assert!(cmds.is_empty());
      "snapshotSaveFailed".into()
    },
    | "staleOrLateReply" => {
      let stale_session = actor_mut(driver).session_id().saturating_sub(1);
      let batch_id = driver.batch_id;
      let (outcomes, cmds) = actor_mut(driver).on_write_result(stale_session, batch_id, Ok(vec![Ok(())]));
      stale_accepted = !outcomes.is_empty() || !cmds.is_empty();
      "staleIgnored".into()
    },
    | other => panic!("unexpected action {other}"),
  };
  snapshot_frame(driver, action, stale_accepted, last_outcome)
}

fn observe(steps: &[Frame]) -> Vec<Frame> {
  let mut driver = new_driver();
  let mut out = Vec::with_capacity(steps.len());
  for step in steps {
    out.push(apply_action(&mut driver, &step.action));
  }
  out
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  if runs.is_empty() {
    return Err("empty trace set".into());
  }
  for (name, steps) in runs {
    let actual = observe(&steps);
    if steps.len() != actual.len() {
      return Err(format!("{name}: expected {} frames, got {}", steps.len(), actual.len()));
    }
    for (index, (expected, observed)) in steps.iter().zip(actual).enumerate() {
      let fields = serde_json::to_value(expected).unwrap();
      let actual = serde_json::to_value(observed).unwrap();
      for (field, want) in fields.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          return Err(format!("{name} step {index} {}.{field}: expected {want}, got {got}", expected.action));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn persistent_actor_replays_all_runs() {
  let traces = include_str!("persistence_recovery_and_journal_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 10);
  assert_eq!(replay(traces), Ok(()));
}

#[test]
fn persistent_actor_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugStaleAccepted_traces.json")),
    Err("timeoutLateCommitTest step 6 staleOrLateReply.staleAccepted: expected true, got false".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugPendingStopResumes_traces.json")),
    Err("pendingStopDeferredTest step 4 receiveHighest(0).phase: expected \"ready\", got \"stopping\"".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugRejectionStopsActor_traces.json")),
    Err("ignoredSnapshotRejectionTest step 8 rejectWrite.phase: expected \"stopped\", got \"ready\"".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugDroppedFinalFlush_traces.json")),
    Err(
      "snapshotFourReplayTest step 8 finishReplayPage.recoveredEvents: expected [], got [\"13/writer-a\",\"14/writer-a\",\"15/writer-b\"]"
        .into()
    )
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugRecoveryNoneSkipsHighest_traces.json")),
    Err("recoveryNoneStartTest step 1 start(true).phase: expected \"ready\", got \"recovering\"".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugBackoffClearsStash_traces.json")),
    Err("backoffStashRetainedTest step 7 backoffElapsed.stashedCount: expected 0, got 2".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugOlderSnapshotClearsNewerRecommendation_traces.json")),
    Err(
      "overlappingSnapshotRecommendationTest step 11 snapshotSavedOk(2).snapshotRecommended: expected false, got true"
        .into()
    )
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugFailedSnapshotClearsRecommendation_traces.json")),
    Err("overlappingSnapshotRecommendationTest step 12 snapshotSavedFailed(4).snapshotRecommended: expected false, got true".into())
  );
}
