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

//! Integration tests for `fraktor-persistence-kernel` covering writer filter,
//! paged replay, snapshot recovery, retention, write coordination,
//! and plugin registry resolution.

use std::{
  future::{ready, Ready},
  num::{NonZeroU32, NonZeroU64, NonZeroUsize},
  sync::Arc,
  task::Waker,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationExtension,
    Serializer, SerializerId, SerializerWithStringManifest,
  },
};
use fraktor_persistence_domain::{
  effector::EffectorPhase,
  event_sourcing::{Recovery, RetentionCriteria, SnapshotSelectionCriteria},
  journal::ReplayFilterConfigError,
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy, PendingRestart},
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  dispatch_load_snapshot, dispatch_read_highest, dispatch_replay_messages, dispatch_write_messages,
  lifecycle::{
    PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor, RestartError, WriteCoordinator,
  },
  replay::{ReplayFailure, ReplayFilter, ReplayFilterMode, ReplayPager},
  resolve_journal, resolve_snapshot_store,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult, WriterUuid},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};

fn waker() -> &'static Waker {
  Waker::noop()
}

fn writer(value: &str) -> WriterUuid {
  WriterUuid::new(value).expect("not empty")
}

fn restart_with_backoff(min_millis: u64, max_millis: u64) -> JournalFailurePolicy {
  let backoff = JournalFailureBackoff::new(Duration::from_millis(min_millis), Duration::from_millis(max_millis));
  JournalFailurePolicy::RestartWithBackoff(backoff.expect("valid delays"))
}

fn rec(pid: &str, seq: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: 100,
    tags: Vec::new(),
    deleted,
  }
}

#[test]
fn replay_filter_repairs_overlapping_writers_together_or_split() {
  let records =
    vec![rec("p1", 13, "A", false), rec("p1", 14, "A", false), rec("p1", 15, "A", false), rec("p1", 15, "B", false)];

  let mut single = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 100, 10).expect("valid bounds");
  let mut out = Vec::new();
  for r in records.clone() {
    out.extend(single.push(r).unwrap());
  }
  out.extend(single.flush());
  let pairs: Vec<(u64, &str)> = out.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_str())).collect();
  assert_eq!(pairs, vec![(13, "A"), (14, "A"), (15, "B")]);

  let mut split = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 2, 10).expect("valid bounds");
  let mut out2 = Vec::new();
  for r in records {
    out2.extend(split.push(r).unwrap());
  }
  out2.extend(split.flush());
  let pairs2: Vec<(u64, &str)> = out2.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_str())).collect();
  assert_eq!(pairs2, vec![(13, "A"), (14, "A"), (15, "B")]);
}

#[test]
fn replay_filter_refuses_zero_window_size_and_max_old_writers() {
  let err_both = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 0, 0).unwrap_err();
  assert_eq!(err_both, ReplayFilterConfigError::ZeroWindowSize);
  assert!(err_both.to_string().contains("windowSize"));

  let err_window = ReplayFilter::new(ReplayFilterMode::Warn, 0, 10).unwrap_err();
  assert_eq!(err_window, ReplayFilterConfigError::ZeroWindowSize);
  assert!(err_window.to_string().contains("windowSize"));

  let err_writers = ReplayFilter::new(ReplayFilterMode::Fail, 100, 0).unwrap_err();
  assert_eq!(err_writers, ReplayFilterConfigError::ZeroMaxOldWriters);
  assert!(err_writers.to_string().contains("maxOldWriters"));

  let cfg_err = PersistenceConfig::new("p1".into()).with_replay_window_size(0).unwrap_err();
  assert_eq!(cfg_err, ReplayFilterConfigError::ZeroWindowSize);
  assert!(cfg_err.to_string().contains("windowSize"));

  let unit_cfg = PersistenceConfig::new("p1".into()).with_replay_window_size(1).expect("1 is accepted");
  assert_eq!(unit_cfg.replay_window_size, NonZeroUsize::new(1).expect("non-zero"));

  assert_eq!(
    run_filter(ReplayFilterMode::RepairByDiscardOld, 1, 1, &[(1, "A"), (2, "B"), (3, "A")]),
    (owned(&[(1, "A"), (2, "B")]), 1, None)
  );
}

#[test]
fn replay_filter_fail_clears_buffer_and_cancels_at_marker() {
  let mut filter = ReplayFilter::new(ReplayFilterMode::Fail, 100, 10).expect("valid bounds");
  assert!(filter.push(rec("p1", 13, "A", false)).unwrap().is_empty());
  assert!(filter.push(rec("p1", 15, "A", false)).unwrap().is_empty());
  let err = filter.push(rec("p1", 15, "B", false)).unwrap_err();
  assert!(matches!(err, JournalError::InvalidSequence { actual: 15, .. }));
  assert!(filter.is_failed());
  assert!(filter.flush().is_empty());
}

type FilterRow = (u64, &'static str);

/// Pushes `rows` and flushes; returns the emitted rows, the warnings, and the first error.
fn run_filter(
  mode: ReplayFilterMode,
  window: usize,
  max_old_writers: usize,
  rows: &[FilterRow],
) -> (Vec<(u64, String)>, u64, Option<JournalError>) {
  let mut filter = ReplayFilter::new(mode, window, max_old_writers).expect("valid bounds");
  let (mut emitted, mut error) = (Vec::new(), None);
  for (seq, writer) in rows {
    match filter.push(rec("p1", *seq, writer, false)) {
      | Ok(released) => emitted.extend(released),
      | Err(err) => error = error.or(Some(err)),
    }
  }
  emitted.extend(filter.flush());
  assert_eq!(filter.is_failed(), error.is_some(), "{mode:?} {rows:?}");
  (emitted.into_iter().map(|r| (r.sequence_nr, r.writer_uuid)).collect(), filter.warnings(), error)
}

fn owned(rows: &[FilterRow]) -> Vec<(u64, String)> {
  rows.iter().map(|(seq, writer)| (*seq, (*writer).into())).collect()
}

#[test]
fn replay_filter_handles_a_sequence_number_that_goes_back_within_one_writer() {
  let rows = [(1, "A"), (2, "A"), (3, "A"), (2, "A"), (4, "A")];
  assert_eq!(
    run_filter(ReplayFilterMode::RepairByDiscardOld, 100, 10, &rows),
    (owned(&[(1, "A"), (2, "A"), (3, "A"), (4, "A")]), 1, None)
  );
  assert_eq!(run_filter(ReplayFilterMode::Warn, 100, 10, &rows), (owned(&rows), 1, None));
  assert_eq!(
    run_filter(ReplayFilterMode::Fail, 100, 10, &rows),
    (Vec::new(), 0, Some(JournalError::InvalidSequence { expected_min: 3, actual: 2 }))
  );
  assert_eq!(run_filter(ReplayFilterMode::Off, 100, 10, &rows), (owned(&rows), 0, None));
}

#[test]
fn replay_filter_keeps_every_event_of_a_correct_history() {
  let histories: [&[FilterRow]; 5] = [
    // One writer, with a gap left by deleted events.
    &[(1, "A"), (2, "A"), (5, "A"), (6, "A")],
    // Pekko accepts an equal number from the same writer.
    &[(1, "A"), (2, "A"), (2, "A"), (3, "A")],
    // Every restart brings a new writer, more of them than the filter remembers.
    &[(1, "D"), (2, "D"), (3, "C"), (4, "B"), (5, "B"), (6, "A")],
    // Events stored before the journal recorded writers.
    &[(13, ""), (14, ""), (15, "A"), (16, "B")],
    // A restart after the events of the earlier writers were deleted.
    &[(9, "B"), (10, "C")],
  ];
  for mode in [ReplayFilterMode::RepairByDiscardOld, ReplayFilterMode::Warn, ReplayFilterMode::Fail] {
    for window in [1, 2, 100] {
      for rows in histories {
        assert_eq!(run_filter(mode, window, 2, rows), (owned(rows), 0, None), "{mode:?} {window} {rows:?}");
      }
    }
  }
}

#[test]
fn replay_filter_matches_pekko_for_overlapping_writers() {
  type Case = (ReplayFilterMode, usize, usize, &'static [FilterRow], &'static [FilterRow], u64);
  let repair = ReplayFilterMode::RepairByDiscardOld;
  let cases: [Case; 6] = [
    // Several old writers.
    (
      repair,
      100,
      10,
      &[(13, "A"), (14, "B"), (15, "C"), (14, "A"), (15, "A"), (15, "B"), (16, "C")],
      &[(13, "A"), (14, "B"), (15, "C"), (16, "C")],
      3,
    ),
    // One warning for each buffered event that the new writer replaces.
    (repair, 100, 10, &[(1, "A"), (2, "A"), (3, "A"), (2, "B"), (3, "B")], &[(1, "A"), (2, "B"), (3, "B")], 2),
    // The new writer continues from its own number, and the replaced writer is old.
    (
      ReplayFilterMode::Warn,
      100,
      10,
      &[(1, "A"), (2, "A"), (3, "A"), (2, "B"), (3, "B"), (4, "A")],
      &[(1, "A"), (2, "A"), (3, "A"), (2, "B"), (3, "B"), (4, "A")],
      3,
    ),
    // An event that left the window is out of reach.
    (repair, 2, 10, &[(1, "A"), (2, "A"), (1, "B")], &[(1, "A"), (1, "B")], 1),
    // The writer seen first is forgotten first: `D` counts as new again, `C` does not.
    (repair, 100, 2, &[(1, "D"), (2, "C"), (3, "B"), (4, "A"), (5, "C")], &[(1, "D"), (2, "C"), (3, "B"), (4, "A")], 1),
    (
      repair,
      100,
      2,
      &[(1, "D"), (2, "C"), (3, "B"), (4, "A"), (5, "D")],
      &[(1, "D"), (2, "C"), (3, "B"), (4, "A"), (5, "D")],
      0,
    ),
  ];
  for (mode, window, max_old, rows, emitted, warnings) in cases {
    assert_eq!(run_filter(mode, window, max_old, rows), (owned(emitted), warnings, None), "{mode:?} {rows:?}");
  }
}

/// Recovers one page of events from one writer and returns the applied numbers and the warnings.
fn recover_page(page: &[u64]) -> (Vec<u64>, u64) {
  let mut actor: PersistentActor<String> = PersistentActor::new(PersistenceConfig::new("p1".into()), writer("w1"));
  drop(actor.start());
  drop(actor.on_snapshot_loaded(1, Ok(None)));
  let (_, cmds) = actor.on_highest_sequence_nr(1, Ok(3));
  let [PersistenceCommand::ReplayPage { session_id, batch_id, .. }] = cmds.as_slice() else {
    panic!("expected ReplayPage, got {cmds:?}");
  };
  let records = page.iter().map(|seq| rec("p1", *seq, "A", false)).collect();
  let (mut outcomes, _) = actor.on_replay_page(*session_id, *batch_id, Ok(records));
  drop(actor.ack_replay_batch(*session_id, *batch_id));
  outcomes.extend(actor.on_replay_page(*session_id, *batch_id, Ok(Vec::new())).0);
  assert_eq!((actor.phase(), actor.last_sequence_nr()), (EffectorPhase::Ready, 3), "{page:?}");
  let applied = outcomes
    .iter()
    .filter_map(|outcome| match outcome {
      | PersistenceOutcome::RecoveredEvent(record) => Some(record.sequence_nr),
      | _ => None,
    })
    .collect();
  (applied, actor.replay_warnings())
}

/// Checks every page of four events with the numbers 1 to 3, in any order.
#[test]
fn recovery_discards_every_sequence_number_that_goes_back_and_counts_it() {
  for code in 0..81_u64 {
    let page = [27, 9, 3, 1].map(|place| code / place % 3 + 1);
    let mut kept: Vec<u64> = Vec::new();
    for seq in page {
      if kept.last().is_none_or(|last| *last <= seq) {
        kept.push(seq);
      }
    }
    let discarded = (page.len() - kept.len()) as u64;
    assert_eq!(recover_page(&page), (kept, discarded), "{page:?}");
  }
}

#[test]
fn replay_filter_records_issues_with_event_metadata_across_modes() {
  let records =
    vec![rec("p1", 13, "A", false), rec("p1", 14, "A", false), rec("p1", 15, "A", false), rec("p1", 15, "B", false)];

  // RepairByDiscardOld: new writer B at 15 overtakes buffered (15, A), discarding A and recording warning naming both.
  let mut repair = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 100, 10).expect("bounds");
  for r in records.clone() {
    drop(repair.push(r).expect("repair"));
  }
  drop(repair.flush());
  let issues = repair.drain_issues();
  assert_eq!(issues.len(), 1);
  assert_eq!(issues[0].persistence_id, "p1");
  assert_eq!(issues[0].sequence_nr, 15);
  assert_eq!(issues[0].writer_uuid, "B");
  assert!(!issues[0].is_error);
  assert!(issues[0].message.contains("Invalid replayed event [sequenceNr=15, writerUUID=B]"));
  assert!(issues[0].message.contains("[sequenceNr=15, writerUUID=A]"));
  assert!(issues[0].message.contains("persistenceId [p1]"));
  assert!(repair.issues().is_empty());

  // OldWriter branch: old writer A arrives after newer writer B and is discarded + logged.
  let mut old_writer = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 100, 10).expect("bounds");
  for r in [rec("p1", 1, "A", false), rec("p1", 2, "B", false), rec("p1", 3, "A", false)] {
    drop(old_writer.push(r).expect("old writer"));
  }
  drop(old_writer.flush());
  let old_issues = old_writer.drain_issues();
  assert_eq!(old_issues.len(), 1);
  assert_eq!((old_issues[0].sequence_nr, old_issues[0].writer_uuid.as_str(), old_issues[0].is_error), (3, "A", false));
  assert!(old_issues[0].message.contains("Invalid replayed event [sequenceNr=3, writerUUID=A]"));

  // Warn: keeps all events and records warning naming the offending event.
  let mut warn = ReplayFilter::new(ReplayFilterMode::Warn, 100, 10).expect("bounds");
  for r in records.clone() {
    drop(warn.push(r).expect("warn"));
  }
  drop(warn.flush());
  let warn_issues = warn.drain_issues();
  assert_eq!(warn_issues.len(), 1);
  assert_eq!(
    (warn_issues[0].sequence_nr, warn_issues[0].writer_uuid.as_str(), warn_issues[0].is_error),
    (15, "B", false)
  );
  assert!(warn_issues[0].message.contains("Invalid replayed event [sequenceNr=15, writerUUID=B]"));

  // Fail: rejects and records an error-level issue naming the offending event.
  let mut fail = ReplayFilter::new(ReplayFilterMode::Fail, 100, 10).expect("bounds");
  let mut err = None;
  for r in records {
    if let Err(e) = fail.push(r) {
      err = Some(e);
      break;
    }
  }
  assert!(err.is_some());
  let fail_issues = fail.drain_issues();
  assert_eq!(fail_issues.len(), 1);
  assert_eq!(
    (fail_issues[0].sequence_nr, fail_issues[0].writer_uuid.as_str(), fail_issues[0].is_error),
    (15, "B", true)
  );
  assert!(fail_issues[0].message.contains("Invalid replayed event [sequenceNr=15, writerUUID=B]"));

  // Clean history emits zero issues.
  let mut clean = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 100, 10).expect("bounds");
  for seq in 1..=3 {
    drop(clean.push(rec("p1", seq, "A", false)).expect("clean"));
  }
  drop(clean.flush());
  assert!(clean.drain_issues().is_empty());
}

fn batch_of(pager: &ReplayPager) -> (u64, u64, u64) {
  match pager.next_read() {
    | Some(PersistenceCommand::ReplayPage { from_sequence_nr, to_sequence_nr, max, .. }) => {
      (from_sequence_nr, to_sequence_nr, max)
    },
    | other => panic!("expected a batch, got {other:?}"),
  }
}

/// The batches of `AsyncWriteJournal.scala:155-224, 378-418`.
#[test]
fn replay_pager_covers_the_range_in_batches_and_ignores_other_recoveries() {
  let mut pager = ReplayPager::new("p1".into(), 1, 7, 1, 5, 4, 2);
  assert_eq!(batch_of(&pager), (1, 2, 4));
  assert_eq!(pager.accept_page(99, 7, Ok(Vec::new())), None);
  assert_eq!(pager.accept_page(1, 99, Ok(Vec::new())), None);
  let events = vec![rec("p1", 2, "A", false), rec("p1", 2, "B", false)];
  assert_eq!(pager.accept_page(1, 7, Ok(events.clone())), Some(Ok(events)));
  assert!(pager.is_awaiting_ack());
  assert_eq!(pager.next_read(), None);
  assert_eq!(pager.accept_page(1, 7, Ok(Vec::new())), None);
  assert!(!pager.ack_batch(1, 99));
  assert!(pager.ack_batch(1, 7));
  assert!(!pager.ack_batch(1, 7));

  // A batch without events does not end the replay. The last batch does.
  assert_eq!(batch_of(&pager), (3, 4, 2));
  assert_eq!(pager.accept_page(1, 7, Ok(Vec::new())), Some(Ok(Vec::new())));
  assert!(pager.ack_batch(1, 7));
  assert_eq!(batch_of(&pager), (5, 5, 2));
  assert_eq!(pager.accept_page(1, 7, Ok(Vec::new())), Some(Ok(Vec::new())));
  assert!(pager.is_closed());
}

#[test]
fn replay_pager_ends_at_the_limit_and_at_the_highest_number() {
  let mut limited = ReplayPager::new("p1".into(), 1, 7, 1, 5, 1, 2);
  assert!(limited.accept_page(1, 7, Ok(vec![rec("p1", 1, "A", false)])).is_some());
  assert!(limited.is_closed());
  assert_eq!(limited.remaining_budget(), 0);

  let mut last = ReplayPager::new("p1".into(), 1, 7, u64::MAX - 1, u64::MAX, u64::MAX, 10);
  assert_eq!(batch_of(&last), (u64::MAX - 1, u64::MAX, u64::MAX));
  assert!(last.accept_page(1, 7, Ok(Vec::new())).is_some());
  assert!(last.is_closed());

  let failure = ReplayFailure { prefix: vec![rec("p1", 1, "A", false)], cause: JournalError::IoFailure("disk".into()) };
  let mut failed = ReplayPager::new("p1".into(), 1, 7, 1, 5, 1, 2);
  assert_eq!(failed.accept_page(1, 7, Err(failure.clone())), Some(Err(failure)));
  assert!(failed.is_closed());
}

#[test]
fn snapshot_4711_with_empty_journal_reads_no_page_and_writes_4712() {
  let mut actor: PersistentActor<String> = PersistentActor::new(PersistenceConfig::new("p1".into()), writer("w1"));
  let (_o, cmds) = actor.start();
  assert!(matches!(cmds.as_slice(), [PersistenceCommand::LoadSnapshot { .. }]));
  let snap = SnapshotRecord {
    persistence_id: "p1".into(),
    sequence_nr: 4711,
    timestamp_millis: 1,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
  };
  let (o, _c) = actor.on_snapshot_loaded(1, Ok(Some(snap)));
  assert!(matches!(o.as_slice(), [PersistenceOutcome::SnapshotOffer(_)]));
  let _c = actor.accept_snapshot(true);
  let (o, c) = actor.on_highest_sequence_nr(1, Ok(0));
  assert!(c.is_empty());
  assert_eq!(o, vec![PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 0, last_sequence_nr: 4711 }]);
  let cmd = actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap();
  match cmd {
    | PersistenceCommand::WriteBatch { batches, .. } => {
      assert_eq!(batches[0].records()[0].sequence_nr, 4712);
    },
    | other => panic!("expected WriteBatch, got {other:?}"),
  }
}

#[test]
fn write_coordinator_serializes_per_id_and_preserves_order_across_ids() {
  let mut coord = WriteCoordinator::new();
  let b1 = JournalWriteBatch::new("a".into(), vec![rec("a", 1, "w", false)]).unwrap();
  let b2 = JournalWriteBatch::new("a".into(), vec![rec("a", 2, "w", false)]).unwrap();
  let b3 = JournalWriteBatch::new("b".into(), vec![rec("b", 1, "w", false)]).unwrap();
  coord.enqueue(1, b1);
  coord.enqueue(2, b2);
  coord.enqueue(3, b3);

  let wave1 = coord.take_ready_batches(10);
  assert_eq!(wave1.len(), 2);
  assert_eq!(wave1[0].persistence_id(), "a");
  assert_eq!(wave1[1].persistence_id(), "b");
  assert!(coord.is_in_flight("a"));
  assert!(coord.is_in_flight("b"));
  assert!(coord.take_ready_batches(10).is_empty());

  let res = coord.complete(Ok(vec![Err(JournalError::Rejected("bad".into())), Ok(())]));
  assert_eq!(res[0].0, "a");
  assert_eq!(res[0].1, 1);
  assert_eq!(res[0].2, Ok(vec![Err(JournalError::Rejected("bad".into()))]));
  assert_eq!(res[1].0, "b");
  assert_eq!(res[1].1, 3);
  assert_eq!(res[1].2, Ok(vec![Ok(())]));

  let wave2 = coord.take_ready_batches(10);
  assert_eq!(wave2.len(), 1);
  assert_eq!(wave2[0].persistence_id(), "a");
}

#[test]
fn classic_default_stash_is_unbounded_and_preserves_order() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  let mut actor: PersistentActor<u64> = PersistentActor::new(config, writer("w1"));
  let (_outcomes, cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {cmds:?}");
  };
  for command in 1..=4097 {
    assert_eq!(actor.on_command(command), PersistenceOutcome::CommandStashed, "command {command}");
  }
  let _ = actor.on_highest_sequence_nr(*session_id, Ok(0));
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  for expected in 1..=4097 {
    assert_eq!(actor.pop_stashed(), Some(expected));
  }
  assert_eq!(actor.pop_stashed(), None);
}

#[test]
fn classic_bounded_stash_overflow_fails_actor_by_default() {
  let mut config = PersistenceConfig::new("p1".into());
  config.stash_capacity = PersistenceConfig::classic_stash_capacity(1);
  assert_eq!(config.stash_capacity, Some(NonZeroU64::MIN));
  assert_eq!(PersistenceConfig::classic_stash_capacity(0), None);
  assert_eq!(PersistenceConfig::classic_stash_capacity(-1), None);
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  assert_eq!(actor.on_command("c1".into()), PersistenceOutcome::CommandStashed);
  assert_eq!(actor.on_command("c2".into()), PersistenceOutcome::StashOverflow("c2".into()));
  assert_eq!(actor.phase(), EffectorPhase::Stopped);
  assert_eq!(actor.on_command("c3".into()), PersistenceOutcome::CommandDiscarded("c3".into()));
  assert_eq!(actor.take_unhandled(), vec![String::from("c1")]);
}

#[test]
fn stash_unstash_and_retention_work_end_to_end() {
  let mut config = PersistenceConfig::typed("p1".into());
  config.recovery = Recovery::None;
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  config.stash_capacity = Some(NonZeroU64::MIN);
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  assert_eq!(actor.on_command("c1".into()), PersistenceOutcome::CommandStashed);
  assert_eq!(actor.on_command("c2".into()), PersistenceOutcome::StashOverflow("c2".into()));
  assert_eq!(actor.stashed_len(), 1);
  let (start_outcomes, start_cmds) = actor.start();
  assert!(start_outcomes.is_empty());
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: start_s, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {start_cmds:?}");
  };
  let (done_outcomes, done_cmds) = actor.on_highest_sequence_nr(*start_s, Ok(0));
  assert!(done_cmds.is_empty());
  assert_eq!(
    done_outcomes,
    vec![PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 0, last_sequence_nr: 0 }]
  );
  assert_eq!(actor.pop_stashed(), Some("c1".into()));

  let cmd = actor.persist(vec![rec("p1", 0, "w1", false), rec("p1", 0, "w1", false)]).unwrap().unwrap();
  let PersistenceCommand::WriteBatch { session_id, batch_id, .. } = cmd else { panic!("expected WriteBatch") };
  let _ = actor.on_write_result(session_id, batch_id, Ok(vec![Ok(())]));
  assert!(actor.snapshot_recommended());

  let (outcomes, cmds) = actor.on_snapshot_saved(session_id, 2, Ok(()), true);
  assert_eq!(outcomes, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: 2 }]);
  assert!(cmds.iter().any(|c| matches!(c, PersistenceCommand::DeleteMessages { to_sequence_nr: 2, .. })));
}

#[test]
fn ready_actor_with_stashed_command_does_not_deliver_newer_command_first() {
  let mut config = PersistenceConfig::typed("p1".into());
  config.recovery = Recovery::None;
  config.stash_capacity = Some(NonZeroU64::new(2).unwrap());
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  assert_eq!(actor.on_command("A".into()), PersistenceOutcome::CommandStashed);

  let (_outcomes, cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {cmds:?}");
  };
  let _ = actor.on_highest_sequence_nr(*session_id, Ok(0));
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  // Command B arrives before A has been popped from the stash: B must wait behind A.
  assert_eq!(actor.on_command("B".into()), PersistenceOutcome::CommandStashed);
  // Stash is now at capacity 2; command C must overflow rather than jump ahead of A.
  assert_eq!(actor.on_command("C".into()), PersistenceOutcome::StashOverflow("C".into()));
  assert_eq!(actor.pop_stashed(), Some("A".into()));
  assert_eq!(actor.pop_stashed(), Some("B".into()));
  assert_eq!(actor.pop_stashed(), None);
  // Once the stash is empty, a new command is immediately ready.
  assert_eq!(actor.on_command("D".into()), PersistenceOutcome::CommandReady("D".into()));
}

#[test]
fn empty_persist_succeeds_when_ready_and_is_refused_when_not_ready() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));

  // Not ready yet (recovering): empty batch is still refused.
  assert!(matches!(actor.persist(Vec::new()), Err(JournalError::Unavailable(_))));

  let (_outcomes, cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {cmds:?}");
  };
  let _ = actor.on_highest_sequence_nr(*session_id, Ok(0));
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  // Ready: empty batch succeeds without emitting a write command or leaving Ready.
  assert_eq!(actor.persist(Vec::new()), Ok(None));
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert_eq!(actor.last_sequence_nr(), 0);
}

#[test]
fn rejected_write_reports_each_event_in_sequence_order() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_outcomes, cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr, got {cmds:?}");
  };
  let _ = actor.on_highest_sequence_nr(*session_id, Ok(0));

  let Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. }) =
    actor.persist(vec![rec("p1", 0, "w1", false), rec("p1", 0, "w1", false)]).unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let cause = JournalError::Rejected("invalid payload".into());
  let (outcomes, cmds) = actor.on_write_result(session_id, batch_id, Ok(vec![Err(cause.clone())]));
  assert!(cmds.is_empty());
  assert_eq!(
    outcomes,
    vec![
      PersistenceOutcome::PersistRejected { sequence_nr: 1, reason: cause.clone() },
      PersistenceOutcome::PersistRejected { sequence_nr: 2, reason: cause },
    ]
  );
  assert_eq!(actor.last_sequence_nr(), 2);
  assert_eq!(actor.phase(), EffectorPhase::Ready);
}

struct StubJournal;
impl JournalPort for StubJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(batches.into_iter().map(|_| Ok(())).collect()))
  }
  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Err(JournalError::Unavailable("stub".into())))
  }
  fn delete_messages_to<'a>(&'a self, _pid: &'a str, _to: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }
  fn read_highest_sequence_nr<'a>(&'a self, _pid: &'a str, _from: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(5))
  }
}

struct StubSnapshotStore;
impl SnapshotStorePort for StubSnapshotStore {
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _pid: &'a str, _criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }
  fn save_snapshot(&self, _snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }
  fn delete_snapshot<'a>(&'a self, _pid: &'a str, _seq: u64, _ts: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }
  fn delete_snapshots<'a>(&'a self, _pid: &'a str, _criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

struct StubRegistry {
  journal_id: PersistencePluginId,
  snapshot_id: PersistencePluginId,
  journal: StubJournal,
  snapshot: StubSnapshotStore,
}

impl PersistencePluginRegistry for StubRegistry {
  fn journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    (id == &self.journal_id).then_some(&self.journal as &dyn ErasedJournal)
  }
  fn snapshot_store(&self, id: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    (id == &self.snapshot_id).then_some(&self.snapshot as &dyn ErasedSnapshotStore)
  }
  fn durable_state_store(&self, _id: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
  fn read_journal(&self, _id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }
  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.journal_id)
  }
  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    Some(&self.snapshot_id)
  }
}

#[test]
fn gat_dispatch_and_plugin_registry_resolution_work() {
  let w = waker();
  let journal = StubJournal;
  let store = StubSnapshotStore;
  assert_eq!(dispatch_read_highest(&journal, "p1", 0, w, || Ok::<(), ()>(())).unwrap(), Ok(5));
  let batch = JournalWriteBatch::new("p1".into(), vec![rec("p1", 1, "w", false)]).unwrap();
  assert_eq!(dispatch_write_messages(&journal, vec![batch], w, || Ok::<(), ()>(())).unwrap(), Ok(vec![Ok(())]));
  assert!(dispatch_replay_messages(&journal, "p1", (1, 5), 10, w, || Ok::<(), ()>(())).unwrap().is_err());
  assert_eq!(
    dispatch_load_snapshot(&store, "p1", SnapshotSelection::latest(), w, || Ok::<(), ()>(())).unwrap(),
    Ok(None)
  );

  let reg = StubRegistry {
    journal_id: PersistencePluginId::new("journal.default").unwrap(),
    snapshot_id: PersistencePluginId::new("snapshot.default").unwrap(),
    journal: StubJournal,
    snapshot: StubSnapshotStore,
  };
  assert!(resolve_journal(&reg, None).is_ok());
  assert!(resolve_snapshot_store(&reg, None).is_ok());
  let missing = PersistencePluginId::new("missing").unwrap();
  assert!(resolve_journal(&reg, Some(&missing)).is_err());
  assert!(resolve_snapshot_store(&reg, Some(&missing)).is_err());
}

#[test]
fn custom_recovery_forwards_full_snapshot_selection_bounds() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::Custom {
    from_snapshot: SnapshotSelectionCriteria::new(10, 500, 3, 100),
    to_sequence_nr: 8,
    replay_max: 20,
  };
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_outcomes, cmds) = actor.start();
  let [PersistenceCommand::LoadSnapshot { selection, .. }] = cmds.as_slice() else {
    panic!("expected LoadSnapshot, got {cmds:?}");
  };
  assert_eq!(
    *selection,
    SnapshotSelection { min_sequence_nr: 3, max_sequence_nr: 8, min_timestamp_millis: 100, max_timestamp_millis: 500 }
  );
}

#[test]
fn replay_filter_failure_preserves_previously_released_events() {
  let mut config = PersistenceConfig::new("p1".into());
  config.replay_filter_mode = ReplayFilterMode::Fail;
  config.replay_window_size = NonZeroUsize::new(2).expect("non-zero");
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let _ = actor.start();
  let _ = actor.on_snapshot_loaded(1, Ok(None));
  let (_, cmds) = actor.on_highest_sequence_nr(1, Ok(5));
  let [PersistenceCommand::ReplayPage { session_id, batch_id, .. }] = cmds.as_slice() else {
    panic!("expected ReplayPage, got {cmds:?}");
  };
  let (outcomes, fail_cmds) = actor.on_replay_page(
    *session_id,
    *batch_id,
    Ok(vec![rec("p1", 1, "A", false), rec("p1", 2, "A", false), rec("p1", 2, "B", false)]),
  );
  assert_eq!(outcomes.len(), 2);
  assert!(matches!(&outcomes[0], PersistenceOutcome::RecoveredEvent(r) if r.sequence_nr == 1));
  assert!(matches!(&outcomes[1], PersistenceOutcome::RecoveryFailed(JournalError::InvalidSequence { actual: 2, .. })));
  assert_eq!(fail_cmds, vec![PersistenceCommand::StopActor]);
  assert_eq!(actor.last_sequence_nr(), 1);
}

#[test]
fn write_failure_restarts_with_growing_delays_until_the_limit() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  let backoff = JournalFailureBackoff::new(Duration::from_millis(50), Duration::from_millis(500)).unwrap();
  config.journal_failure_policy =
    JournalFailurePolicy::RestartWithBackoff(backoff.with_max_restarts(NonZeroU32::new(2).unwrap()));
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_, start_cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: init_s, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let _ = actor.on_highest_sequence_nr(*init_s, Ok(0));

  let PersistenceCommand::WriteBatch { session_id: s1, batch_id: b1, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let (_, cmds1) = actor.on_write_result(s1, b1, Err(JournalError::Unavailable("down".into())));
  assert_eq!(cmds1, vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay: Duration::from_millis(50) }]);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);

  let (restart_outcomes, restart_cmds) = actor.restart(writer("w2")).unwrap();
  assert!(restart_outcomes.is_empty());
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: r1_s, .. }] = restart_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr after backoff, got {restart_cmds:?}");
  };
  let (r1_done, r1_done_cmds) = actor.on_highest_sequence_nr(*r1_s, Ok(1));
  assert!(r1_done_cmds.is_empty());
  assert_eq!(r1_done, vec![PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 1, last_sequence_nr: 1 }]);
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let PersistenceCommand::WriteBatch { session_id: s2, batch_id: b2, batches: batches2 } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  assert_eq!(batches2[0].records()[0].sequence_nr, 2);
  let (_, cmds2) = actor.on_write_result(s2, b2, Err(JournalError::Unavailable("down".into())));
  assert_eq!(cmds2, vec![PersistenceCommand::ScheduleBackoff { attempt: 2, delay: Duration::from_millis(100) }]);

  let (_, restart_cmds2) = actor.restart(writer("w3")).unwrap();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: r2_s, .. }] = restart_cmds2.as_slice() else {
    panic!("expected ReadHighestSequenceNr after second backoff");
  };
  let _ = actor.on_highest_sequence_nr(*r2_s, Ok(2));
  let PersistenceCommand::WriteBatch { session_id: s3, batch_id: b3, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let (_, cmds3) = actor.on_write_result(s3, b3, Err(JournalError::Unavailable("down".into())));
  assert_eq!(cmds3, vec![PersistenceCommand::StopActor]);
  assert_eq!(actor.phase(), EffectorPhase::Stopped);
  assert_eq!(actor.restart(writer("w4")), Err(RestartError::NotPending));
}

#[test]
fn an_error_of_a_single_batch_rejects_it_and_uses_its_numbers() {
  let mut actor: PersistentActor<String> = PersistentActor::new(PersistenceConfig::new("p1".into()), writer("w1"));
  drop(actor.start());
  drop(actor.on_snapshot_loaded(1, Ok(None)));
  drop(actor.on_highest_sequence_nr(1, Ok(0)));
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  let causes = [
    JournalError::Rejected("refused".into()),
    JournalError::Serialization("unknown type".into()),
    JournalError::IoFailure("event too large".into()),
    JournalError::Unavailable("tag index down".into()),
    JournalError::InvalidSequence { expected_min: 1, actual: 0 },
  ];
  for (reason, first) in causes.into_iter().zip([1, 3, 5, 7, 9]) {
    let persisted = actor.persist(vec![rec("p1", 0, "w1", false), rec("p1", 0, "w1", false)]).unwrap().unwrap();
    let PersistenceCommand::WriteBatch { session_id, batch_id, .. } = persisted else {
      panic!("expected WriteBatch, got {persisted:?}");
    };
    let (outcomes, commands) = actor.on_write_result(session_id, batch_id, Ok(vec![Err(reason.clone())]));
    assert_eq!(
      outcomes,
      vec![
        PersistenceOutcome::PersistRejected { sequence_nr: first, reason: reason.clone() },
        PersistenceOutcome::PersistRejected { sequence_nr: first + 1, reason },
      ]
    );
    assert!(commands.is_empty());
    assert_eq!((actor.phase(), actor.last_sequence_nr()), (EffectorPhase::Ready, first + 1));
  }
}

#[test]
fn write_coordinator_keeps_a_failure_of_the_call_apart_from_a_rejection() {
  let down = JournalError::Unavailable("down".into());
  let stored = Ok(vec![Ok(())]);
  let cases = [(Ok(Vec::new()), Some(stored)), (Err(down.clone()), Some(Err(down))), (Ok(vec![Ok(()); 3]), None)];
  for (answer, expected) in cases {
    let mut coord = WriteCoordinator::new();
    for (batch_id, id) in [(1, "a"), (2, "b")] {
      coord.enqueue(batch_id, JournalWriteBatch::new(id.into(), vec![rec(id, 1, "w", false)]).unwrap());
    }
    assert_eq!(coord.take_ready_batches(10).len(), 2);
    for (_, _, result) in coord.complete(answer) {
      match &expected {
        | Some(expected) => assert_eq!(&result, expected),
        | None => assert!(matches!(result, Err(JournalError::Unavailable(_))), "{result:?}"),
      }
    }
  }
}

/// Starts an actor on an empty journal, writes one event, and answers the write.
fn answer_one_write(decisions: Vec<Result<(), JournalError>>) -> (Vec<PersistenceOutcome<String>>, EffectorPhase, u64) {
  let mut actor: PersistentActor<String> = PersistentActor::new(PersistenceConfig::new("p1".into()), writer("w1"));
  drop(actor.start());
  drop(actor.on_snapshot_loaded(1, Ok(None)));
  drop(actor.on_highest_sequence_nr(1, Ok(0)));
  let command = actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap();
  let PersistenceCommand::WriteBatch { session_id, batch_id, .. } = command else {
    panic!("expected WriteBatch, got {command:?}");
  };
  let (outcomes, _) = actor.on_write_result(session_id, batch_id, Ok(decisions));
  (outcomes, actor.phase(), actor.last_sequence_nr())
}

#[test]
fn an_empty_answer_of_the_journal_stores_the_events() {
  let (outcomes, phase, last) = answer_one_write(Vec::new());
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::Persisted { sequence_nr: 1, .. }]), "{outcomes:?}");
  assert_eq!((phase, last), (EffectorPhase::Ready, 1));
}

#[test]
fn a_wrong_number_of_decisions_fails_the_write() {
  let (outcomes, phase, _) = answer_one_write(vec![Ok(()), Ok(())]);
  assert!(
    matches!(outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]),
    "{outcomes:?}"
  );
  assert_ne!(phase, EffectorPhase::Ready);
}

#[test]
fn late_recovery_step_timeout_does_not_fail_later_recovery_step() {
  let mut actor: PersistentActor<String> = PersistentActor::new(PersistenceConfig::new("p1".into()), writer("w1"));
  let (_, start_cmds) = actor.start();
  let [PersistenceCommand::LoadSnapshot { session_id, batch_id: load_batch, .. }] = start_cmds.as_slice() else {
    panic!("expected LoadSnapshot");
  };
  let (_, highest_cmds) = actor.on_snapshot_loaded(*session_id, Ok(None));
  let [PersistenceCommand::ReadHighestSequenceNr { batch_id: highest_batch, .. }] = highest_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let (stale_outcomes, stale_cmds) = actor.on_timeout(*session_id, *load_batch);
  assert!(stale_outcomes.is_empty() && stale_cmds.is_empty());
  assert!(matches!(actor.phase(), EffectorPhase::Recovering { .. }));

  let (_, replay_cmds) = actor.on_highest_sequence_nr(*session_id, Ok(2));
  let [PersistenceCommand::ReplayPage { batch_id: replay_batch, .. }] = replay_cmds.as_slice() else {
    panic!("expected ReplayPage");
  };
  let (stale2_outcomes, stale2_cmds) = actor.on_timeout(*session_id, *highest_batch);
  assert!(stale2_outcomes.is_empty() && stale2_cmds.is_empty());

  let (timeout_outcomes, timeout_cmds) = actor.on_timeout(*session_id, *replay_batch);
  assert!(matches!(timeout_outcomes.as_slice(), [PersistenceOutcome::RecoveryFailed(_)]));
  assert_eq!(timeout_cmds, vec![PersistenceCommand::StopActor]);
}

#[test]
fn write_coordinator_holds_next_wave_until_active_wave_completes() {
  let mut coord = WriteCoordinator::new();
  coord.enqueue(1, JournalWriteBatch::new("a".into(), vec![rec("a", 1, "w", false)]).unwrap());
  coord.enqueue(2, JournalWriteBatch::new("b".into(), vec![rec("b", 1, "w", false)]).unwrap());
  coord.enqueue(3, JournalWriteBatch::new("c".into(), vec![rec("c", 1, "w", false)]).unwrap());

  let wave1 = coord.take_ready_batches(2);
  assert_eq!(wave1.len(), 2);
  assert!(coord.take_ready_batches(2).is_empty());
  assert!(!coord.is_in_flight("c"));

  let res1 = coord.complete(Ok(vec![Ok(()), Ok(())]));
  assert_eq!(res1.len(), 2);
  let wave2 = coord.take_ready_batches(2);
  assert_eq!(wave2.len(), 1);
  assert_eq!(wave2[0].persistence_id(), "c");
}

#[test]
fn snapshot_saved_after_session_bump_still_emits_retention_deletes() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_, start_cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: init_s, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let _ = actor.on_highest_sequence_nr(*init_s, Ok(0));
  let PersistenceCommand::WriteBatch { session_id: s1, batch_id: b1, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false), rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_write_result(s1, b1, Ok(vec![Ok(())]));
  assert!(actor.snapshot_recommended());

  let PersistenceCommand::WriteBatch { session_id: s2, batch_id: b2, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_timeout(s2, b2);
  assert!(actor.session_id() > s1);

  let (outcomes, cmds) = actor.on_snapshot_saved(s1, 2, Ok(()), true);
  assert_eq!(outcomes, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: 2 }]);
  assert!(cmds.iter().any(|c| matches!(c, PersistenceCommand::DeleteMessages { to_sequence_nr: 2, .. })));
  assert!(!actor.snapshot_recommended());
}

fn retaining_actor(delete_events: bool) -> PersistentActor<String> {
  let mut config = PersistenceConfig::new("p1".into());
  config.journal_failure_policy = restart_with_backoff(100, 30_000);
  config.recovery = Recovery::None;
  config.retention = RetentionCriteria::snapshot_every(2, 1, delete_events).unwrap();
  let mut actor = PersistentActor::new(config, writer("w1"));
  actor.start();
  actor.on_highest_sequence_nr(1, Ok(0));
  actor
}

/// Persists `events` events in one write.
fn persist_events(actor: &mut PersistentActor<String>, events: usize) {
  let records = (0..events).map(|_| rec("p1", 0, "w1", false)).collect();
  let Ok(Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. })) = actor.persist(records) else {
    panic!("expected WriteBatch");
  };
  actor.on_write_result(session_id, batch_id, Ok(vec![Ok(())]));
}

/// Bounds of the deletions after a snapshot at `sequence_nr` was saved.
fn deletions_after_save(actor: &mut PersistentActor<String>, sequence_nr: u64) -> Vec<(&'static str, u64)> {
  let (outcomes, commands) = actor.on_snapshot_saved(actor.session_id(), sequence_nr, Ok(()), false);
  assert_eq!(outcomes, [PersistenceOutcome::SnapshotSaved { sequence_nr }]);
  let bound = |command| match command {
    | PersistenceCommand::DeleteMessages { to_sequence_nr, .. } => ("events", to_sequence_nr),
    | PersistenceCommand::DeleteSnapshots { selection, .. } => ("snapshots", selection.max_sequence_nr),
    | other => panic!("not a deletion: {other:?}"),
  };
  commands.into_iter().map(bound).collect()
}

#[test]
fn retention_skips_a_period_that_ends_before_the_last_deletions_did() {
  let mut actor = retaining_actor(true);
  let session = actor.session_id();
  persist_events(&mut actor, 4);
  assert_eq!(deletions_after_save(&mut actor, 4), [("events", 2)]);
  persist_events(&mut actor, 2);
  assert!(!actor.snapshot_recommended(), "the events are not deleted yet");
  assert!(actor.on_messages_deleted(session, 2, &Ok(()), false).is_some());
  persist_events(&mut actor, 2);
  assert!(!actor.snapshot_recommended(), "the snapshots are not deleted yet");
  actor.on_snapshots_deleted(0);
  actor.on_snapshots_deleted(session + 1);
  persist_events(&mut actor, 2);
  assert!(!actor.snapshot_recommended(), "no known session answered");
  actor.on_snapshots_deleted(session);
  assert!(!actor.snapshot_recommended(), "the skipped periods ask for nothing");

  persist_events(&mut actor, 2);
  assert!(actor.snapshot_recommended());
  assert_eq!(deletions_after_save(&mut actor, 12), [("events", 10)]);
  let failed = Err(JournalError::IoFailure("disk full".into()));
  assert_eq!(actor.on_messages_deleted(session, 10, &failed, false), None);
  persist_events(&mut actor, 2);
  assert!(actor.snapshot_recommended(), "a failed deletion ends retention");
}

#[test]
fn retention_without_deletion_of_events_waits_for_the_snapshots() {
  let mut actor = retaining_actor(false);
  persist_events(&mut actor, 4);
  assert_eq!(deletions_after_save(&mut actor, 4), [("snapshots", 2)]);
  persist_events(&mut actor, 2);
  assert!(!actor.snapshot_recommended());
  actor.on_snapshots_deleted(actor.session_id());
  persist_events(&mut actor, 2);
  assert!(actor.snapshot_recommended());
}

#[test]
fn a_restart_ends_retention() {
  let mut actor = retaining_actor(true);
  persist_events(&mut actor, 4);
  assert_eq!(deletions_after_save(&mut actor, 4), [("events", 2)]);
  let Ok(Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. })) =
    actor.persist(vec![rec("p1", 0, "w1", false)])
  else {
    panic!("expected WriteBatch");
  };
  actor.on_timeout(session_id, batch_id);
  actor.restart(writer("w2")).expect("a pending restart");
  actor.on_highest_sequence_nr(actor.session_id(), Ok(4));
  persist_events(&mut actor, 2);
  assert!(actor.snapshot_recommended());
}

/// The answer to a deletion from before a restart comes while the next snapshot is saved.
#[test]
fn a_late_answer_during_a_save_does_not_skip_the_next_period() {
  let mut actor = retaining_actor(true);
  let before_restart = actor.session_id();
  persist_events(&mut actor, 4);
  assert_eq!(deletions_after_save(&mut actor, 4), [("events", 2)]);
  let Ok(Some(PersistenceCommand::WriteBatch { session_id, batch_id, .. })) =
    actor.persist(vec![rec("p1", 0, "w1", false)])
  else {
    panic!("expected WriteBatch");
  };
  actor.on_timeout(session_id, batch_id);
  actor.restart(writer("w2")).expect("a pending restart");
  actor.on_highest_sequence_nr(actor.session_id(), Ok(4));

  persist_events(&mut actor, 2);
  let failed = Err(JournalError::IoFailure("disk full".into()));
  assert_eq!(actor.on_messages_deleted(before_restart, 2, &failed, false), None);
  assert!(actor.snapshot_recommended(), "the snapshot at 6 is still due");
  assert_eq!(deletions_after_save(&mut actor, 6), [("events", 4)]);
  persist_events(&mut actor, 2);
  assert!(actor.snapshot_recommended());
}

#[test]
fn failed_snapshot_save_ends_retention_until_the_next_period() {
  let mut actor = retaining_actor(true);
  persist_events(&mut actor, 4);
  let failed = Err(SnapshotError::IoFailure("disk full".into()));
  let (outcomes, commands) = actor.on_snapshot_saved(actor.session_id(), 4, failed, false);
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::SnapshotSaveFailed(_)]));
  assert_eq!(commands, []);
  assert!(!actor.snapshot_recommended());

  persist_events(&mut actor, 1);
  assert_eq!(deletions_after_save(&mut actor, 5), [], "the application chose the snapshot at 5");
  persist_events(&mut actor, 1);
  assert_eq!(deletions_after_save(&mut actor, 6), [("events", 4)]);
}

#[test]
fn snapshot_older_than_the_due_one_deletes_nothing() {
  let mut actor = retaining_actor(true);
  // One write ends the periods at 2 and 4, so that the snapshot is due after its last event.
  persist_events(&mut actor, 5);
  assert_eq!(deletions_after_save(&mut actor, 4), []);
  assert!(actor.snapshot_recommended());
  persist_events(&mut actor, 2);
  assert_eq!(deletions_after_save(&mut actor, 7), [("events", 5)], "a later snapshot answers");
  assert!(!actor.snapshot_recommended());
}

#[test]
fn snapshot_save_clears_recommendation_after_non_triggering_event_and_ignores_stale_lower_save() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  config.journal_failure_policy = restart_with_backoff(100, 30_000);
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_, start_cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let _ = actor.on_highest_sequence_nr(*session_id, Ok(0));

  let PersistenceCommand::WriteBatch { session_id: s1, batch_id: b1, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false), rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_write_result(s1, b1, Ok(vec![Ok(())]));
  let PersistenceCommand::WriteBatch { session_id: s1_next, batch_id: b1_next, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_write_result(s1_next, b1_next, Ok(vec![Ok(())]));
  assert_eq!(actor.last_sequence_nr(), 3);
  assert!(actor.snapshot_recommended());

  let (ok2, _) = actor.on_snapshot_saved(s1, 2, Ok(()), true);
  assert_eq!(ok2, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: 2 }]);
  assert!(!actor.snapshot_recommended());

  let PersistenceCommand::WriteBatch { session_id: s_fail, batch_id: b_fail, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_timeout(s_fail, b_fail);
  let (_, retry_cmds) = actor.restart(writer("w2")).unwrap();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: s2, .. }] = retry_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let _ = actor.on_highest_sequence_nr(*s2, Ok(3));
  let PersistenceCommand::WriteBatch { session_id: s2_w, batch_id: b2_w, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let _ = actor.on_write_result(s2_w, b2_w, Ok(vec![Ok(())]));
  assert_eq!(actor.last_sequence_nr(), 4);
  assert!(actor.snapshot_recommended());

  let (stale_outcomes, _) = actor.on_snapshot_saved(s1, 2, Ok(()), true);
  assert_eq!(stale_outcomes, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: 2 }]);
  assert!(actor.snapshot_recommended());
}

#[test]
fn deleted_events_delete_the_snapshots_below_them() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  config.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let session = actor.session_id();
  actor.start();
  // Pekko ignores a result that arrives during recovery.
  assert_eq!(actor.on_messages_deleted(session, 4, &Ok(()), false), None);
  actor.on_highest_sequence_nr(session, Ok(0));

  let Some(PersistenceCommand::DeleteSnapshots { session_id, persistence_id, selection }) =
    actor.on_messages_deleted(session, 4, &Ok(()), false)
  else {
    panic!("expected DeleteSnapshots");
  };
  assert_eq!((session_id, persistence_id.as_str()), (session, "p1"));
  assert_eq!((selection.min_sequence_nr, selection.max_sequence_nr), (0, 3));

  let failed = Err(JournalError::IoFailure("disk full".into()));
  assert_eq!(actor.on_messages_deleted(session, 4, &failed, false), None);
  assert_eq!(actor.on_messages_deleted(0, 4, &Ok(()), false), None);
  assert_eq!(actor.on_messages_deleted(session + 1, 4, &Ok(()), false), None);
  assert_eq!(actor.on_messages_deleted(session, 4, &Ok(()), true), None);
  assert_eq!(actor.on_messages_deleted(session, 1, &Ok(()), false), None);
}

#[test]
fn zero_replay_page_size_clamps_and_completes_recovery() {
  let mut config = PersistenceConfig::new("p1".into());
  config.replay_page_size = 0;
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let _ = actor.start();
  let _ = actor.on_snapshot_loaded(1, Ok(None));
  let (_, cmds) = actor.on_highest_sequence_nr(1, Ok(2));
  let [PersistenceCommand::ReplayPage { session_id, batch_id, from_sequence_nr: 1, to_sequence_nr: 1, .. }] =
    cmds.as_slice()
  else {
    panic!("expected a batch of one number, got {cmds:?}");
  };
  let (o1, _) = actor.on_replay_page(*session_id, *batch_id, Ok(vec![rec("p1", 1, "w1", false)]));
  assert!(o1.is_empty());
  let next = actor.ack_replay_batch(*session_id, *batch_id);
  assert!(matches!(next, Some(PersistenceCommand::ReplayPage { from_sequence_nr: 2, to_sequence_nr: 2, .. })));
  let (o2, _) = actor.on_replay_page(*session_id, *batch_id, Ok(Vec::new()));
  assert!(o2.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryCompleted { last_sequence_nr: 2, .. })));
}

#[test]
fn recovery_none_reads_highest_sequence_nr_including_after_backoff() {
  let mut config = PersistenceConfig::new("p1".into());
  config.recovery = Recovery::None;
  config.journal_failure_policy = restart_with_backoff(100, 30_000);
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));

  let (outcomes, cmds) = actor.start();
  assert!(outcomes.is_empty());
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: s1, from_sequence_nr: 0, .. }] = cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr for Recovery::None, got {cmds:?}");
  };
  assert!(actor.persist(vec![rec("p1", 0, "w1", false)]).is_err());

  let (done, done_cmds) = actor.on_highest_sequence_nr(*s1, Ok(42));
  assert!(done_cmds.is_empty());
  assert_eq!(done, vec![PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 42, last_sequence_nr: 42 }]);
  assert_eq!(actor.last_sequence_nr(), 42);

  let PersistenceCommand::WriteBatch { session_id: ws1, batch_id: wb1, batches: b1 } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  assert_eq!(b1[0].records()[0].sequence_nr, 43);

  let (_, timeout_cmds) = actor.on_timeout(ws1, wb1);
  assert!(matches!(timeout_cmds.as_slice(), [PersistenceCommand::ScheduleBackoff { attempt: 1, .. }]));

  let (bo_outcomes, bo_cmds) = actor.restart(writer("w2")).unwrap();
  assert!(bo_outcomes.is_empty());
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: s2, from_sequence_nr: 0, .. }] = bo_cmds.as_slice()
  else {
    panic!("expected ReadHighestSequenceNr after backoff for Recovery::None, got {bo_cmds:?}");
  };
  assert_ne!(*s2, *s1);
  assert!(actor.persist(vec![rec("p1", 0, "w1", false)]).is_err());

  let (bo_done, bo_done_cmds) = actor.on_highest_sequence_nr(*s2, Ok(43));
  assert!(bo_done_cmds.is_empty());
  assert_eq!(bo_done, vec![PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 43, last_sequence_nr: 43 }]);
  let PersistenceCommand::WriteBatch { batches: b2, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  assert_eq!(b2[0].records()[0].sequence_nr, 44);
}

#[test]
fn write_failure_backoff_preserves_stashed_commands_in_fifo_order() {
  let mut config = PersistenceConfig::typed("p1".into());
  config.recovery = Recovery::None;
  config.journal_failure_policy = restart_with_backoff(100, 30_000);
  config.stash_capacity = Some(NonZeroU64::new(3).unwrap());
  let mut actor: PersistentActor<String> = PersistentActor::new(config, writer("w1"));
  let (_, start_cmds) = actor.start();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: s1, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  let _ = actor.on_highest_sequence_nr(*s1, Ok(10));

  let PersistenceCommand::WriteBatch { session_id: ws1, batch_id: wb1, .. } =
    actor.persist(vec![rec("p1", 0, "w1", false)]).unwrap().unwrap()
  else {
    panic!("expected WriteBatch");
  };
  assert_eq!(actor.on_command("c1".into()), PersistenceOutcome::CommandStashed);
  assert_eq!(actor.on_command("c2".into()), PersistenceOutcome::CommandStashed);
  assert_eq!(actor.stashed_len(), 2);

  let (_, fail_cmds) = actor.on_write_result(ws1, wb1, Err(JournalError::Unavailable("io".into())));
  assert!(matches!(fail_cmds.as_slice(), [PersistenceCommand::ScheduleBackoff { attempt: 1, .. }]));
  assert_eq!(actor.stashed_len(), 2);
  assert_eq!(actor.pop_stashed(), None);

  let (_, retry_cmds) = actor.restart(writer("w2")).unwrap();
  let [PersistenceCommand::ReadHighestSequenceNr { session_id: s2, .. }] = retry_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  assert_eq!(actor.stashed_len(), 2);
  assert_eq!(actor.on_command("c3".into()), PersistenceOutcome::CommandStashed);
  assert_eq!(actor.on_command("c4".into()), PersistenceOutcome::StashOverflow("c4".into()));
  assert_eq!(actor.pop_stashed(), None);

  let _ = actor.on_highest_sequence_nr(*s2, Ok(11));
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert_eq!(actor.pop_stashed(), Some("c1".into()));
  assert_eq!(actor.pop_stashed(), Some("c2".into()));
  assert_eq!(actor.pop_stashed(), Some("c3".into()));
  assert_eq!(actor.pop_stashed(), None);
}

/// An actor that waits for the answer to a write, with the commands 1 and 2 stashed.
fn writing_actor(config: PersistenceConfig) -> (PersistentActor<u32>, u64, u64) {
  let mut actor = PersistentActor::new(config, writer("w1"));
  drop(actor.start());
  drop(actor.on_snapshot_loaded(1, Ok(None)));
  drop(actor.on_highest_sequence_nr(1, Ok(0)));
  let command = actor.persist(vec![rec("p1", 0, "", false)]).unwrap().unwrap();
  let PersistenceCommand::WriteBatch { session_id, batch_id, .. } = command else {
    panic!("expected WriteBatch, got {command:?}");
  };
  for id in [1, 2] {
    assert_eq!(actor.on_command(id), PersistenceOutcome::CommandStashed);
  }
  (actor, session_id, batch_id)
}

#[test]
fn a_failed_write_stops_the_actor_by_default_and_hands_over_its_commands() {
  let (mut actor, session_id, batch_id) = writing_actor(PersistenceConfig::new("p1".into()));
  assert!(actor.take_unhandled().is_empty());
  let (outcomes, commands) = actor.on_timeout(session_id, batch_id);
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(commands, vec![PersistenceCommand::StopActor]);
  assert_eq!((actor.phase(), actor.pending_restart()), (EffectorPhase::Stopped, None));
  assert_eq!(actor.restart(writer("w2")), Err(RestartError::NotPending));
  assert_eq!(actor.take_unhandled(), vec![1, 2]);
  assert!(actor.take_unhandled().is_empty());
}

#[test]
fn an_actor_that_waits_for_a_restart_keeps_its_commands_until_a_stop() {
  let mut config = PersistenceConfig::new("p1".into());
  config.journal_failure_policy = restart_with_backoff(5, 5);
  let (mut actor, session_id, batch_id) = writing_actor(config);
  let (_, commands) = actor.on_timeout(session_id, batch_id);
  let delay = Duration::from_millis(5);
  assert_eq!(commands, vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay }]);
  assert_eq!(actor.pending_restart(), Some(PendingRestart { attempt: 1, delay }));
  assert_eq!(actor.restart(writer("w1")), Err(RestartError::SameWriter));
  assert!(actor.take_unhandled().is_empty());
  assert_eq!(actor.pending_restart(), Some(PendingRestart { attempt: 1, delay }));

  assert_eq!(actor.request_stop(), Some(PersistenceCommand::StopActor));
  assert_eq!(actor.pending_restart(), None);
  assert_eq!(actor.restart(writer("w2")), Err(RestartError::NotPending));
  assert_eq!(actor.take_unhandled(), vec![1, 2]);
}

#[test]
fn a_restarted_actor_writes_as_its_new_writer() {
  let mut config = PersistenceConfig::new("p1".into());
  config.journal_failure_policy = restart_with_backoff(1, 1);
  let (mut actor, session_id, batch_id) = writing_actor(config);
  drop(actor.on_timeout(session_id, batch_id));
  drop(actor.restart(writer("w2")).unwrap());
  let session_id = actor.session_id();
  drop(actor.on_snapshot_loaded(session_id, Ok(None)));
  drop(actor.on_highest_sequence_nr(session_id, Ok(0)));
  let command = actor.persist(vec![rec("p1", 0, "", false)]).unwrap().unwrap();
  let PersistenceCommand::WriteBatch { batches, .. } = command else {
    panic!("expected WriteBatch, got {command:?}");
  };
  assert_eq!(batches[0].records()[0].writer_uuid, "w2");
}

#[derive(Debug, PartialEq, Eq)]
struct DomainEvent(String);

struct StrictStringManifestSerializer;
impl Serializer for StrictStringManifestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(101)
  }
  fn class_name(&self) -> &str {
    "example.StrictStringManifestSerializer"
  }
  fn include_manifest(&self) -> bool {
    true
  }
  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let event = message.downcast_ref::<DomainEvent>().ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::NotSerializable, "expected DomainEvent payload")
    })?;
    Ok(event.0.as_bytes().to_vec())
  }
  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::NotSerializable, "string manifest required"))
  }
  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for StrictStringManifestSerializer {
  fn manifest(&self, _message: &Message) -> String {
    "ser.string.v1".into()
  }
  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if manifest != "ser.string.v1" {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("unexpected serializer manifest: {manifest}"),
      ));
    }
    let decoded = String::from_utf8(bytes.to_vec())
      .map_err(|_| SerializationError::new(SerializationErrorKind::NotSerializable, "invalid utf-8 payload"))?;
    Ok(Message::new(DomainEvent(decoded)))
  }
}

#[test]
fn persistent_repr_keeps_string_manifest_serializer_separate_from_adapter_manifest() {
  let setup = SerializationSetup::new(|cx| {
    let ty = cx.types().register::<DomainEvent>("example.DomainEvent");
    vec![SerializerDetails::new("strict", Arc::new(StrictStringManifestSerializer), vec![ty])]
  });
  let system = ActorSystem::with_setup(
    "PersistenceReprManifestTest",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(setup),
  );
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");

  let repr = PersistentRepr {
    persistence_id: "p1".into(),
    sequence_nr: 7,
    writer_uuid: "w1".into(),
    timestamp_millis: 1234,
    manifest: "adapter.v2".into(),
    tags: vec!["tag-1".into()],
    deleted: false,
    payload: Message::new(DomainEvent(String::from("order-created"))),
    sender: None,
  };
  let record = repr.to_journal_record(serialization.as_ref()).expect("encode with string manifest");
  assert_eq!(record.serializer_id, 101);
  assert_eq!(record.manifest, "ser.string.v1");
  assert_eq!(record.adapter_manifest, "adapter.v2");

  let decoded = PersistentRepr::from_journal_record(&record, serialization.as_ref()).expect("decode cleanly");
  assert_eq!(decoded.manifest, "adapter.v2");
  assert_eq!(decoded.payload.downcast_ref::<DomainEvent>(), Some(&DomainEvent(String::from("order-created"))));

  let empty_adapter =
    PersistentRepr { manifest: String::new(), payload: Message::new(DomainEvent(String::from("plain"))), ..repr };
  let empty_record = empty_adapter.to_journal_record(serialization.as_ref()).expect("encode empty adapter manifest");
  assert_eq!(empty_record.manifest, "ser.string.v1");
  assert_eq!(empty_record.adapter_manifest, "");
  let empty_decoded = PersistentRepr::from_journal_record(&empty_record, serialization.as_ref()).expect("decode plain");
  assert_eq!(empty_decoded.manifest, "");
  assert_eq!(empty_decoded.payload.downcast_ref::<DomainEvent>(), Some(&DomainEvent(String::from("plain"))));
}

#[test]
fn recovery_replaying_full_period_recommends_snapshot_without_deletions() {
  let recover_with = |criteria: RetentionCriteria, replayed: u64| -> PersistentActor<String> {
    let mut cfg = PersistenceConfig::new("p-rec-snap".into());
    cfg.retention = criteria;
    let mut actor: PersistentActor<String> = PersistentActor::new(cfg, writer("w-rec"));
    let (_, start_cmds) = actor.start();
    assert!(matches!(start_cmds.as_slice(), [PersistenceCommand::LoadSnapshot { .. }]));
    let (_, hi_cmds) = actor.on_snapshot_loaded(actor.session_id(), Ok(None));
    assert!(matches!(hi_cmds.as_slice(), [PersistenceCommand::ReadHighestSequenceNr { .. }]));
    let (_, page_cmds) = actor.on_highest_sequence_nr(actor.session_id(), Ok(replayed));
    if replayed > 0 {
      let [PersistenceCommand::ReplayPage { session_id, batch_id, .. }] = page_cmds.as_slice() else {
        panic!("expected ReplayPage, got {page_cmds:?}");
      };
      let rows: Vec<JournalRecord> = (1..=replayed).map(|s| rec("p-rec-snap", s, "w1", false)).collect();
      let (outcomes, _) = actor.on_replay_page(*session_id, *batch_id, Ok(rows));
      assert!(outcomes.iter().any(
        |o| matches!(o, PersistenceOutcome::RecoveryCompleted { last_sequence_nr, .. } if *last_sequence_nr == replayed)
      ));
    }
    actor
  };

  // Replaying 5 events with snapshot_every(5, 1, true) recommends a snapshot at 5 whose save deletes nothing.
  let mut full = recover_with(RetentionCriteria::snapshot_every(5, 1, true).expect("valid"), 5);
  assert!(full.snapshot_recommended());
  let (saved_out, del_cmds) = full.on_snapshot_saved(full.session_id(), 5, Ok(()), false);
  assert!(matches!(saved_out.as_slice(), [PersistenceOutcome::SnapshotSaved { sequence_nr: 5 }]));
  assert!(del_cmds.is_empty(), "recovery snapshot must use SnapshotWithoutRetention");
  assert!(!full.snapshot_recommended());

  // Replaying fewer than 5 events recommends no snapshot.
  let short = recover_with(RetentionCriteria::snapshot_every(5, 1, true).expect("valid"), 4);
  assert!(!short.snapshot_recommended());

  // Disabled retention recommends no snapshot regardless of replayed count.
  let disabled = recover_with(RetentionCriteria::Disabled, 5);
  assert!(!disabled.snapshot_recommended());
}
