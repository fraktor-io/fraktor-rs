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

//! Integration tests for `fraktor-persistence-kernel` covering the writer filter,
//! paged replay, write coordination, configuration defaults, and plugin registry resolution.

use std::{
  borrow::Cow,
  future::{ready, Ready},
  num::{NonZeroU64, NonZeroUsize},
  ptr,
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
use fraktor_persistence_domain::{effector::StashOverflowStrategy, journal::ReplayFilterConfigError};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  dispatch_load_snapshot, dispatch_read_highest, dispatch_replay_messages, dispatch_write_messages,
  lifecycle::{PersistenceCommand, PersistenceConfig, WriteCoordinator},
  replay::{ReplayFailure, ReplayFilter, ReplayFilterMode, ReplayPager},
  resolve_journal, resolve_snapshot_store, OperationTimeout, OperationTimeouts,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};

fn waker() -> &'static Waker {
  Waker::noop()
}

fn rec(pid: &str, seq: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: Arc::default(),
    adapter_manifest: Arc::default(),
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
  let pairs: Vec<(u64, &str)> = out.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_ref())).collect();
  assert_eq!(pairs, vec![(13, "A"), (14, "A"), (15, "B")]);

  let mut split = ReplayFilter::new(ReplayFilterMode::RepairByDiscardOld, 2, 10).expect("valid bounds");
  let mut out2 = Vec::new();
  for r in records {
    out2.extend(split.push(r).unwrap());
  }
  out2.extend(split.flush());
  let pairs2: Vec<(u64, &str)> = out2.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_ref())).collect();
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
  (emitted.into_iter().map(|r| (r.sequence_nr, r.writer_uuid.to_string())).collect(), filter.warnings(), error)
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
  let missing = PersistencePluginId::new("missing").expect("a valid id");
  for (id, found) in [(None, true), (Some(&missing), false)] {
    assert_eq!(resolve_journal(&reg, id).is_ok(), found, "journal {id:?}");
    assert_eq!(resolve_snapshot_store(&reg, id).is_ok(), found, "snapshot store {id:?}");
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
  fn manifest(&self, _message: &Message) -> Cow<'static, str> {
    Cow::Borrowed("ser.string.v1")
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

  for (adapter_manifest, event) in [("adapter.v2", "order-created"), ("", "plain")] {
    let repr = PersistentRepr {
      persistence_id: "p1".into(),
      sequence_nr: 7,
      writer_uuid: "w1".into(),
      timestamp_millis: 1234,
      manifest: adapter_manifest.into(),
      tags: vec!["tag-1".into()],
      deleted: false,
      payload: Message::new(DomainEvent(event.into())),
      sender: None,
    };
    let record = repr.to_journal_record(serialization.as_ref()).expect("encode with string manifest");
    assert_eq!(record.serializer_id, 101);
    assert_eq!(record.manifest.as_ref(), "ser.string.v1");
    assert_eq!(record.adapter_manifest.as_ref(), adapter_manifest);

    let decoded = PersistentRepr::from_journal_record(&record, serialization.as_ref()).expect("decode cleanly");
    assert!(Arc::ptr_eq(&repr.persistence_id, &record.persistence_id));
    assert!(Arc::ptr_eq(&repr.writer_uuid, &record.writer_uuid));
    assert!(Arc::ptr_eq(&repr.manifest, &record.adapter_manifest));
    assert!(Arc::ptr_eq(&decoded.persistence_id, &record.persistence_id));
    assert!(Arc::ptr_eq(&decoded.writer_uuid, &record.writer_uuid));
    assert!(Arc::ptr_eq(&decoded.manifest, &record.adapter_manifest));
    let batch = JournalWriteBatch::new(Arc::clone(&record.persistence_id), vec![record]).unwrap();
    assert!(ptr::eq(batch.persistence_id(), &*batch.records()[0].persistence_id));
    assert_eq!(decoded.manifest.as_ref(), adapter_manifest);
    assert_eq!(decoded.payload.downcast_ref::<DomainEvent>(), Some(&DomainEvent(event.into())));
  }
}

/// `EventSourcedSettings.scala:64-65`, `Stash.scala:148-186` and `reference.conf:20-23` of `persistence`.
#[test]
fn persistence_config_has_the_stash_defaults_of_pekko() {
  let typed = Some(PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY);
  for (config, capacity, strategy) in [
    (PersistenceConfig::new("p1".into()), None, StashOverflowStrategy::Fail),
    (PersistenceConfig::typed("p1".into()), typed, StashOverflowStrategy::Discard),
  ] {
    assert_eq!(config.persistence_id, "p1");
    assert_eq!((config.stash_capacity, config.stash_overflow_strategy), (capacity, strategy));
  }
  assert_eq!(PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY.get(), 4096);
  for (limit, capacity) in [(i64::MIN, None), (-1, None), (0, None), (1, Some(1)), (i64::MAX, Some(i64::MAX as u64))] {
    assert_eq!(PersistenceConfig::classic_stash_capacity(limit).map(NonZeroU64::get), capacity, "{limit}");
  }
}

#[test]
fn operation_timeouts_limit_each_operation() {
  let after = |seconds| Some(Duration::from_secs(seconds));
  let one = OperationTimeouts::uniform(OperationTimeout::After(Duration::from_secs(1)));
  let cases = [
    (OperationTimeouts::default(), [after(10), after(20), after(30), after(30), None]),
    (OperationTimeouts::uniform(OperationTimeout::Unlimited), [None; 5]),
    (one, [after(1); 5]),
  ];
  for (timeouts, limits) in cases {
    let OperationTimeouts { journal, snapshot, replay, state_recovery, state_write } = timeouts;
    assert_eq!([journal, snapshot, replay, state_recovery, state_write].map(OperationTimeout::limit), limits);
  }
}
