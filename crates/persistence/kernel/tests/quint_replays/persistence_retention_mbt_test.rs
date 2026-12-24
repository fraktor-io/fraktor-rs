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

//! Replays the snapshots and deletions that retention asks for (#2429, #2423).

use std::{collections::BTreeSet, time::Duration};

use fraktor_persistence_domain::{
  effector::EffectorPhase,
  event_sourcing::{Recovery, RetentionCriteria, SnapshotSelectionCriteria},
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::lifecycle::{PersistenceCommand, PersistenceConfig, PersistentActor};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, WriterUuid},
  snapshot::SnapshotError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_retention_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Request {
  kind: String,
  bound: u64,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Stored {
  events_deleted_to: u64,
  snapshots: BTreeSet<u64>,
  requests: Vec<Request>,
  recommended: bool,
  recovering: bool,
}

/// The actor with a store that answers one deletion at a time.
#[derive(Default)]
struct Retention {
  actor: Option<PersistentActor<String>>,
  only_one: bool,
  last_seq: u64,
  events_deleted_to: u64,
  snapshots: BTreeSet<u64>,
  requests: Vec<PersistenceCommand>,
}

impl Retention {
  fn configure(&mut self, criteria: RetentionCriteria, only_one: bool) {
    let mut config = PersistenceConfig::new("p1".into());
    config.recovery = Recovery::Custom {
      from_snapshot: SnapshotSelectionCriteria::NONE,
      to_sequence_nr: u64::MAX,
      replay_max: u64::MAX,
    };
    config.retention = criteria;
    let backoff = JournalFailureBackoff::new(Duration::from_millis(1), Duration::from_millis(1));
    config.journal_failure_policy = JournalFailurePolicy::RestartWithBackoff(backoff.expect("valid delays"));
    let mut actor = PersistentActor::new(config, WriterUuid::new("w1").expect("not empty"));
    actor.start();
    actor.on_highest_sequence_nr(actor.session_id(), Ok(0));
    self.actor = Some(actor);
    self.only_one = only_one;
  }

  fn actor(&mut self) -> &mut PersistentActor<String> {
    self.actor.as_mut().expect("a configured actor")
  }

  fn persist(&mut self, seq: u64) {
    let actor = self.actor();
    let events = (actor.last_sequence_nr()..seq).map(|_| event()).collect();
    let Ok(Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. })) = actor.persist(events) else {
      panic!("a batch to write up to {seq}");
    };
    actor.on_write_result(session_id, batch_id, Ok(vec![Ok(())]));
    assert_eq!(actor.last_sequence_nr(), seq, "last sequence number");
    self.last_seq = seq;
  }

  /// Restarts the actor after a write that never reached the store.
  fn restart(&mut self) {
    let actor = self.actor();
    let Ok(Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. })) = actor.persist(vec![event()]) else {
      panic!("a batch to write");
    };
    actor.on_timeout(session_id, batch_id);
    let next_writer = WriterUuid::new(format!("w{}", actor.session_id())).expect("not empty");
    actor.restart(next_writer).expect("a pending restart");
  }

  fn recovered(&mut self, replayed: u64) {
    let last_seq = self.last_seq;
    let actor = self.actor();
    let session_id = actor.session_id();
    let (_, mut cmds) = actor.on_highest_sequence_nr(session_id, Ok(last_seq));
    let start_seq = last_seq.saturating_sub(replayed).saturating_add(1);
    let mut emitted = 0_u64;
    while let Some(cmd) = cmds.pop() {
      let PersistenceCommand::ReplayPage { session_id, batch_id, from_sequence_nr, to_sequence_nr, max, .. } = cmd
      else {
        continue;
      };
      let remaining = replayed.saturating_sub(emitted);
      let limit = usize::try_from(max.min(remaining)).unwrap_or(usize::MAX);
      let rows: Vec<JournalRecord> = (from_sequence_nr..=to_sequence_nr)
        .filter(|&seq| replayed > 0 && seq >= start_seq)
        .take(limit)
        .map(|seq| {
          let mut rec = event();
          rec.sequence_nr = seq;
          rec.writer_uuid = "w1".into();
          rec
        })
        .collect();
      emitted = emitted.saturating_add(u64::try_from(rows.len()).unwrap_or(u64::MAX));
      let (_, next_cmds) = actor.on_replay_page(session_id, batch_id, Ok(rows));
      cmds.extend(next_cmds);
      if let Some(next_page) = actor.ack_replay_batch(session_id, batch_id) {
        cmds.push(next_page);
      }
    }
    assert_eq!(actor.last_sequence_nr(), last_seq, "last sequence number");
  }

  fn save(&mut self, seq: u64, ok: bool) {
    let only_one = self.only_one;
    let saved = if ok { Ok(()) } else { Err(SnapshotError::IoFailure("disk full".into())) };
    if ok && only_one {
      self.snapshots.clear();
    }
    self.snapshots.extend(ok.then_some(seq));
    let session = self.actor().session_id();
    let (_, commands) = self.actor().on_snapshot_saved(session, seq, saved, only_one);
    self.requests.extend(commands);
  }

  fn answer_oldest(&mut self, ok: bool) {
    match self.requests.remove(0) {
      | PersistenceCommand::DeleteMessages { session_id, to_sequence_nr, .. } => {
        let only_one = self.only_one;
        let deleted = if ok { Ok(()) } else { Err(JournalError::IoFailure("disk full".into())) };
        if ok {
          self.events_deleted_to = self.events_deleted_to.max(to_sequence_nr);
        }
        let next = self.actor().on_messages_deleted(session_id, to_sequence_nr, &deleted, only_one);
        self.requests.extend(next);
      },
      | PersistenceCommand::DeleteSnapshots { session_id, selection, .. } => {
        self.snapshots.retain(|seq| !ok || !(selection.min_sequence_nr..=selection.max_sequence_nr).contains(seq));
        self.actor().on_snapshots_deleted(session_id);
      },
      | other => panic!("not a deletion: {other:?}"),
    }
  }
}

fn event() -> JournalRecord {
  JournalRecord {
    persistence_id: "p1".into(),
    sequence_nr: 0,
    payload: b"event".to_vec(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

impl ReplayDriver for Retention {
  type State = Stored;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Configure" => {
        let criteria =
          RetentionCriteria::snapshot_every(pick(step, "every"), pick(step, "keep"), pick(step, "deleteEvents"));
        self.configure(criteria.expect("valid criteria"), pick(step, "onlyOne"));
      },
      | "Persist" => self.persist(pick(step, "seq")),
      | "Save" => self.save(pick(step, "seq"), pick(step, "ok")),
      | "Delete" => self.answer_oldest(pick(step, "ok")),
      | "Restart" => self.restart(),
      | "Recovered" => self.recovered(pick(step, "replayed")),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let requests = self.requests.iter().map(|request| match request {
      | PersistenceCommand::DeleteMessages { to_sequence_nr, .. } => {
        Request { kind: "events".into(), bound: *to_sequence_nr }
      },
      | PersistenceCommand::DeleteSnapshots { selection, .. } => {
        Request { kind: "snapshots".into(), bound: selection.max_sequence_nr }
      },
      | other => panic!("not a deletion: {other:?}"),
    });
    Ok(Stored {
      events_deleted_to: self.events_deleted_to,
      snapshots: self.snapshots.clone(),
      requests: requests.collect(),
      recommended: self.actor.as_ref().is_some_and(PersistentActor::snapshot_recommended),
      recovering: self.actor.as_ref().is_some_and(|actor| matches!(actor.phase(), EffectorPhase::Recovering { .. })),
    })
  }
}

impl Driver for Retention {
  type State = Stored;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Retention> for Stored {
  fn from_driver(driver: &Retention) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retention_replays_all_runs() {
  let runs = [
    ("deleteEventsTest", 12),
    ("snapshotsWaitForEventsTest", 7),
    ("eventDeletionFailsTest", 12),
    ("snapshotDeletionFailsTest", 12),
    ("failedSaveEndsRetentionTest", 12),
    ("deletionsSkipPeriodTest", 13),
    ("dueSnapshotSkipsPeriodTest", 8),
    ("twoPeriodsInOneWriteTest", 5),
    ("laterSnapshotAnswersTest", 5),
    ("ownSnapshotTest", 10),
    ("keepEventsTest", 8),
    ("onlyOneSnapshotTest", 8),
    ("onlyOneKeepsEventsTest", 6),
    ("recoveryIgnoresDeletionTest", 13),
    ("restartForgetsDueSnapshotTest", 7),
    ("lateAnswerTest", 13),
    ("lateFailureDuringSaveTest", 12),
    ("recoveryFullPeriodRecommendsSnapshotNoDeleteTest", 8),
    ("recoveryShortReplayRecommendsNoneTest", 5),
  ];
  replay_mbt(SPEC, &runs, Retention::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retention_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugDeleteBaseSnapshot",
      run: "deleteEventsTest",
      edits: &[("request(\"snapshots\", bound - 1)", "request(\"snapshots\", bound)")],
      violates: ("remainingEventsReplay", "delete"),
      diverges: r#"deleteEventsTest step 6 Delete.requests: expected [{"bound":2,"kind":"snapshots"}], got [{"bound":1,"kind":"snapshots"}]"#,
    },
    Mutant {
      name: "BugDeleteSnapshotsWithEvents",
      run: "snapshotsWaitForEventsTest",
      edits: &[(
        "if (c.deleteEvents) request(\"events\", if (c.onlyOne) seq else deleteUpper(c, seq))",
        "if (c.deleteEvents) (if (c.onlyOne) [] else request(\"snapshots\", deleteUpper(c, seq))).concat(request(\"events\", if (c.onlyOne) seq else deleteUpper(c, seq)))",
      )],
      violates: ("oneRetentionAtATime", "save"),
      diverges: r#"snapshotsWaitForEventsTest step 5 Save.requests: expected [{"bound":2,"kind":"snapshots"},{"bound":2,"kind":"events"}], got [{"bound":2,"kind":"events"}]"#,
    },
    Mutant {
      name: "BugDeleteSnapshotsAfterFailure",
      run: "eventDeletionFailsTest",
      edits: &[("ok and events and not(recovering)", "events and not(recovering)")],
      violates: ("remainingEventsReplay", "delete"),
      diverges: r#"eventDeletionFailsTest step 10 Delete.requests: expected [{"bound":3,"kind":"snapshots"}], got []"#,
    },
    Mutant {
      name: "BugDeleteOnlySnapshot",
      run: "onlyOneSnapshotTest",
      edits: &[("if (c.onlyOne) [] else request(\"snapshots\", bound - 1)", "request(\"snapshots\", bound - 1)")],
      violates: ("onlyOneKeepsItsSnapshot", "delete"),
      diverges: r#"onlyOneSnapshotTest step 4 Delete.requests: expected [{"bound":1,"kind":"snapshots"}], got []"#,
    },
    Mutant {
      name: "BugKeepOneFewer",
      run: "keepEventsTest",
      edits: &[("max(0, seq - c.keep * c.every)", "max(0, seq - (c.keep - 1) * c.every)")],
      violates: ("recentSnapshotsStay", "delete"),
      diverges: r#"keepEventsTest step 3 Save.requests: expected [{"bound":2,"kind":"snapshots"}], got []"#,
    },
    Mutant {
      name: "BugOwnSnapshotDeletes",
      run: "ownSnapshotTest",
      edits: &[("requests' = if (ok and runsRetention)", "requests' = if (ok)")],
      violates: ("onlyAskedSnapshotsDelete", "save"),
      diverges: r#"ownSnapshotTest step 5 Save.requests: expected [{"bound":1,"kind":"events"}], got []"#,
    },
    Mutant {
      name: "BugFailedSaveStaysDue",
      run: "failedSaveEndsRetentionTest",
      edits: &[("val nextDue = if (asked) 0 else due", "val nextDue = if (asked and ok) 0 else due")],
      violates: ("anySaveAnswersRetention", "save"),
      diverges: "failedSaveEndsRetentionTest step 5 Save.recommended: expected true, got false",
    },
    Mutant {
      name: "BugOverlappingRetention",
      run: "deletionsSkipPeriodTest",
      edits: &[("endsPeriod and not(dueWithRetention) and not(inProgress)", "endsPeriod and not(dueWithRetention)")],
      violates: ("oneRetentionAtATime", "persist"),
      diverges: "deletionsSkipPeriodTest step 6 Persist.recommended: expected true, got false",
    },
    Mutant {
      name: "BugDeleteDuringRecovery",
      run: "recoveryIgnoresDeletionTest",
      edits: &[("ok and events and not(recovering)", "ok and events")],
      violates: ("recoveryAsksForNothing", "delete"),
      diverges: r#"recoveryIgnoresDeletionTest step 7 Delete.requests: expected [{"bound":1,"kind":"snapshots"}], got []"#,
    },
    Mutant {
      name: "BugRestartKeepsWaiting",
      run: "lateAnswerTest",
      edits: &[(
        "due' = 0,\n    dueWithRetention' = false,\n    inProgress' = false,\n    recommended'",
        "due' = 0,\n    dueWithRetention' = false,\n    inProgress' = inProgress,\n    recommended'",
      )],
      violates: ("restartEndsRetention", "restart"),
      diverges: "lateAnswerTest step 8 Persist.recommended: expected false, got true",
    },
    Mutant {
      name: "BugLateAnswerIgnored",
      run: "lateFailureDuringSaveTest",
      edits: &[("(inProgress and following != [])", "(inProgress and (following != [] or due > 0))")],
      violates: ("lastAnswerEndsRetention", "delete"),
      diverges: "lateFailureDuringSaveTest step 11 Persist.recommended: expected false, got true",
    },
    Mutant {
      name: "BugForgetOldSnapshots",
      run: "snapshotsWaitForEventsTest",
      edits: &[("if (c.onlyOne) [] else request(\"snapshots\", bound - 1)", "[]")],
      violates: ("oldSnapshotsGo", "delete"),
      diverges: r#"snapshotsWaitForEventsTest step 6 Delete.requests: expected [], got [{"bound":1,"kind":"snapshots"}]"#,
    },
    Mutant {
      name: "BugNoRecoverySnapshot",
      run: "recoveryFullPeriodRecommendsSnapshotNoDeleteTest",
      edits: &[("val wantsSnapshot = replayed >= config.every", "val wantsSnapshot = false")],
      violates: ("recoveryPeriodRecommendation", "recoveredInStep"),
      diverges: "recoveryFullPeriodRecommendsSnapshotNoDeleteTest step 4 Recovered.recommended: expected false, got true",
    },
    Mutant {
      name: "BugRecoverySnapshotDeletesEvents",
      run: "recoveryFullPeriodRecommendsSnapshotNoDeleteTest",
      edits: &[("due' = nextDue,\n      dueWithRetention' = false,", "due' = nextDue,\n      dueWithRetention' = wantsSnapshot,")],
      violates: ("recoveryPeriodRecommendation", "recoveredInStep"),
      diverges: r#"recoveryFullPeriodRecommendsSnapshotNoDeleteTest step 5 Save.requests: expected [{"bound":2,"kind":"events"}], got []"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Retention::default);
}
