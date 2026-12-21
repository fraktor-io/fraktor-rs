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

use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, ReplayFailure},
  snapshot::SnapshotRecord,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Frame {
  action: String,
  phase: String,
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
  last_outcome: String,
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

fn make_record(seq: u64, writer: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: "p-1".into(),
    sequence_nr: seq,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

fn observe(steps: &[Frame]) -> Vec<Frame> {
  let mut config = PersistenceConfig::new("p-1".into(), "writer-b".into());
  config.replay_page_size = 2;
  let mut actor: PersistentActor<String> = PersistentActor::new(config);
  let mut batch_id = 0u64;
  let mut snapshot_accepted = false;
  let mut replay_from = 1u64;
  let mut pages_read = 0u64;
  let mut awaiting_ack = false;
  let mut stop_pending = false;
  let mut in_backoff = false;
  let mut out = Vec::with_capacity(steps.len());

  for step in steps {
    let mut stale_accepted = false;
    let last_outcome: String;
    let (action_name, arg_str) = match step.action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (step.action.as_str(), ""),
    };
    match action_name {
      | "init" => {
        let (_outcomes, cmds) = actor.start();
        let [PersistenceCommand::LoadSnapshot { batch_id: b, .. }] = cmds.as_slice() else {
          panic!("expected LoadSnapshot, got {cmds:?}");
        };
        batch_id = *b;
        last_outcome = "init".into();
      },
      | "acceptSnapshot" => {
        let seq: u64 = arg_str.trim().parse().unwrap();
        let snap = SnapshotRecord {
          persistence_id: "p-1".into(),
          sequence_nr: seq,
          timestamp_millis: 10,
          payload: Vec::new(),
          serializer_id: 1,
          manifest: String::new(),
        };
        let (outcomes, _cmds) = actor.on_snapshot_loaded(actor.session_id(), Ok(Some(snap)));
        assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotOffer(_)]));
        let cmds = actor.accept_snapshot(true);
        let [PersistenceCommand::ReadHighestSequenceNr { batch_id: b, .. }] = cmds.as_slice() else {
          panic!("expected ReadHighestSequenceNr, got {cmds:?}");
        };
        batch_id = *b;
        snapshot_accepted = true;
        replay_from = seq + 1;
        last_outcome = "snapshotAccepted".into();
      },
      | "ignoreSnapshot" => {
        let snap = SnapshotRecord {
          persistence_id: "p-1".into(),
          sequence_nr: 4,
          timestamp_millis: 10,
          payload: Vec::new(),
          serializer_id: 1,
          manifest: String::new(),
        };
        let (_outcomes, _cmds) = actor.on_snapshot_loaded(actor.session_id(), Ok(Some(snap)));
        let cmds = actor.accept_snapshot(false);
        let [PersistenceCommand::ReadHighestSequenceNr { batch_id: b, .. }] = cmds.as_slice() else {
          panic!("expected ReadHighestSequenceNr, got {cmds:?}");
        };
        batch_id = *b;
        snapshot_accepted = false;
        replay_from = 1;
        last_outcome = "snapshotIgnored".into();
      },
      | "receiveHighest" => {
        let h: u64 = arg_str.trim().parse().unwrap();
        let (outcomes, cmds) = actor.on_highest_sequence_nr(actor.session_id(), Ok(h));
        if let Some(PersistenceCommand::ReplayPage { batch_id: b, .. }) = cmds.first() {
          batch_id = *b;
          last_outcome = "replayStarted".into();
        } else {
          assert!(matches!(outcomes.first(), Some(PersistenceOutcome::RecoveryCompleted { .. })));
          last_outcome = "recoveryCompleted".into();
        }
      },
      | "receiveReplayPage" => {
        let parts: Vec<&str> = arg_str.split(',').map(str::trim).collect();
        let done: bool = parts[1].parse().unwrap();
        let rows = if !done {
          vec![make_record(13, "writer-a"), make_record(14, "writer-a")]
        } else {
          vec![make_record(15, "writer-a"), make_record(15, "writer-b")]
        };
        let (outcomes, _cmds) = actor.on_replay_page(actor.session_id(), batch_id, Ok(rows));
        pages_read += 1;
        if done && !outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryCompleted { .. })) {
          let _ = actor.ack_replay_batch(actor.session_id(), batch_id);
          let (done_outcomes, _done_cmds) = actor.on_replay_page(actor.session_id(), batch_id, Ok(Vec::new()));
          assert!(done_outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryCompleted { .. })));
        }
        awaiting_ack = !done;
        last_outcome = if awaiting_ack { "pageReceived".into() } else { "recoveryCompleted".into() };
      },
      | "ackReplayBatch" => {
        let next = actor.ack_replay_batch(actor.session_id(), batch_id);
        assert!(matches!(next, Some(PersistenceCommand::ReplayPage { .. })));
        awaiting_ack = false;
        last_outcome = "batchAcked".into();
      },
      | "samePageFailure" => {
        let prefix_seq: u64 = arg_str.trim().parse().unwrap();
        let failure = ReplayFailure {
          prefix: vec![make_record(prefix_seq, "writer-a")],
          cause: JournalError::IoFailure("disk error".into()),
        };
        let (outcomes, cmds) = actor.on_replay_page(actor.session_id(), batch_id, Err(failure));
        assert!(outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))));
        assert!(outcomes.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryFailed(_))));
        assert!(matches!(cmds.as_slice(), [PersistenceCommand::StopActor]));
        pages_read += 1;
        awaiting_ack = false;
        last_outcome = "recoveryFailed".into();
      },
      | "requestStop" => {
        let _cmd = actor.request_stop();
        stop_pending = true;
        last_outcome = "stopRequested".into();
      },
      | "startPersist" => {
        let cmd = actor.persist(vec![make_record(0, "writer-b")]).unwrap();
        if let PersistenceCommand::WriteBatch { batch_id: b, .. } = cmd {
          batch_id = b;
        }
        last_outcome = "persistStarted".into();
      },
      | "commitWrite" => {
        let (outcomes, _cmds) = actor.on_write_result(actor.session_id(), batch_id, Ok(vec![Ok(())]));
        assert!(matches!(outcomes.first(), Some(PersistenceOutcome::Persisted { .. })));
        last_outcome = "persisted".into();
      },
      | "rejectWrite" => {
        let rejection = JournalError::Rejected("invalid payload".into());
        let (outcomes, _cmds) = actor.on_write_result(actor.session_id(), batch_id, Ok(vec![Err(rejection)]));
        assert!(matches!(outcomes.first(), Some(PersistenceOutcome::PersistRejected { .. })));
        last_outcome = "rejected".into();
      },
      | "timeoutWrite" => {
        let (outcomes, cmds) = actor.on_timeout(actor.session_id(), batch_id);
        assert!(matches!(outcomes.first(), Some(PersistenceOutcome::PersistFailed { uncertain_commit: true, .. })));
        assert!(matches!(cmds.first(), Some(PersistenceCommand::ScheduleBackoff { .. })));
        in_backoff = true;
        last_outcome = "writeTimeout".into();
      },
      | "backoffElapsed" => {
        let (_outcomes, cmds) = actor.on_backoff_elapsed();
        let [PersistenceCommand::LoadSnapshot { batch_id: b, .. }] = cmds.as_slice() else {
          panic!("expected LoadSnapshot after backoff, got {cmds:?}");
        };
        batch_id = *b;
        snapshot_accepted = false;
        replay_from = 1;
        pages_read = 0;
        awaiting_ack = false;
        stop_pending = false;
        in_backoff = false;
        last_outcome = "backoffRestart".into();
      },
      | "staleOrLateReply" => {
        let stale_session = actor.session_id().saturating_sub(1);
        let (outcomes, cmds) = actor.on_write_result(stale_session, batch_id, Ok(vec![Ok(())]));
        stale_accepted = !outcomes.is_empty() || !cmds.is_empty();
        last_outcome = "staleIgnored".into();
      },
      | other => panic!("unexpected action {other}"),
    }
    out.push(Frame {
      action: step.action.clone(),
      phase: phase_label(actor.phase(), in_backoff),
      session_id: actor.session_id(),
      batch_id,
      snapshot_accepted,
      journal_highest: actor.journal_highest_sequence_nr(),
      last_seq: actor.last_sequence_nr(),
      replay_from,
      pages_read,
      awaiting_ack,
      stop_pending,
      stale_accepted,
      last_outcome,
    });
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
  assert_eq!(runs.len(), 7);
  assert_eq!(replay(traces), Ok(()));
}

#[test]
fn persistent_actor_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugStaleAccepted_traces.json")),
    Err("timeoutLateCommitTest step 5 staleOrLateReply.staleAccepted: expected true, got false".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugPendingStopResumes_traces.json")),
    Err("pendingStopDeferredTest step 3 receiveHighest(0).phase: expected \"ready\", got \"stopping\"".into())
  );
  assert_eq!(
    replay(include_str!("persistence_recovery_and_journal_BugRejectionStopsActor_traces.json")),
    Err("ignoredSnapshotRejectionTest step 5 rejectWrite.phase: expected \"stopped\", got \"ready\"".into())
  );
}
