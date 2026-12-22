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

//! Plugin TCK conformance with an async Tokio mock backend, direct vs registry driving,
//! and supervised task lifecycle tests (#946).

use std::{
  collections::BTreeMap,
  future::{pending, ready, Future, Ready},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll},
  time::Duration,
};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_kernel::lifecycle::PersistenceCommand;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{
    JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayFailure, ReplayRead, ReplayResult, WriteResult,
  },
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::{
  dilated,
  tck::{DurableStateStoreTck, JournalTck, SnapshotStoreTck, TckMode},
};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  sync::{oneshot, Notify},
  task::yield_now,
  time::{sleep, timeout},
};

enum AsyncMockFuture<T: Send + 'static> {
  Lazy {
    handle: Handle,
    gate: Option<Arc<Notify>>,
    panics: bool,
    work: Option<Box<dyn FnOnce() -> T + Send + 'static>>,
  },
  Running(oneshot::Receiver<T>),
  Done,
}

impl<T: Send + 'static> AsyncMockFuture<T> {
  fn new(handle: Handle, gate: Option<Arc<Notify>>, panics: bool, work: impl FnOnce() -> T + Send + 'static) -> Self {
    Self::Lazy { handle, gate, panics, work: Some(Box::new(work)) }
  }
}

impl<T: Send + 'static> Unpin for AsyncMockFuture<T> {}

impl<T: Send + 'static> Future for AsyncMockFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if let Self::Lazy { handle, gate, panics, work } = this {
      let job = work.take().expect("lazy work exists once");
      let gate_opt = gate.take();
      let panics = *panics;
      let (tx, rx) = oneshot::channel();
      drop(handle.spawn(async move {
        yield_now().await;
        if let Some(notify) = gate_opt {
          notify.notified().await;
        }
        assert!(!panics, "injected async mock plugin panic");
        drop(tx.send(job()));
      }));
      *this = Self::Running(rx);
    }
    match this {
      | Self::Running(rx) => match Pin::new(rx).poll(cx) {
        | Poll::Ready(Ok(val)) => {
          *this = Self::Done;
          Poll::Ready(val)
        },
        | Poll::Ready(Err(_)) => {
          *this = Self::Done;
          panic!("async mock worker cancelled or panicked");
        },
        | Poll::Pending => Poll::Pending,
      },
      | Self::Done => panic!("AsyncMockFuture polled after completion"),
      | Self::Lazy { .. } => panic!("lazy state transitioned before poll"),
    }
  }
}

#[derive(Clone)]
struct AsyncMockJournal {
  handle: Handle,
  rows: Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>,
  highest: Arc<Mutex<BTreeMap<String, u64>>>,
  fail_replay_after: Arc<Mutex<Option<usize>>>,
  gate: Arc<Mutex<Option<Arc<Notify>>>>,
  gate_taken: Arc<Notify>,
  panic_next: Arc<AtomicBool>,
}

impl AsyncMockJournal {
  fn new(handle: Handle) -> Self {
    Self {
      handle,
      rows: Arc::new(Mutex::new(BTreeMap::new())),
      highest: Arc::new(Mutex::new(BTreeMap::new())),
      fail_replay_after: Arc::new(Mutex::new(None)),
      gate: Arc::new(Mutex::new(None)),
      gate_taken: Arc::new(Notify::new()),
      panic_next: Arc::new(AtomicBool::new(false)),
    }
  }

  fn set_replay_failure_after(&self, prefix_len: Option<usize>) {
    *self.fail_replay_after.lock().expect("lock") = prefix_len;
  }

  fn arm_gate(&self, notify: Arc<Notify>) {
    *self.gate.lock().expect("lock") = Some(notify);
  }

  fn arm_panic(&self) {
    self.panic_next.store(true, Ordering::SeqCst);
    *self.gate.lock().expect("lock") = None;
  }

  fn clear_gate(&self) {
    if let Some(notify) = self.gate.lock().expect("lock").take() {
      notify.notify_one();
    }
  }

  /// Binds the armed panic and gate to the request being created, so a detached job of an
  /// earlier request cannot consume a fault armed for a later one.
  fn take_faults(&self) -> (Option<Arc<Notify>>, bool) {
    let panics = self.panic_next.swap(false, Ordering::SeqCst);
    let gate = self.gate.lock().expect("lock").take();
    if gate.is_some() {
      self.gate_taken.notify_one();
    }
    (gate, panics)
  }
}

impl JournalPort for AsyncMockJournal {
  type DeleteFuture<'a> = AsyncMockFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = AsyncMockFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = AsyncMockFuture<ReplayResult>;
  type WriteFuture<'a> = AsyncMockFuture<WriteResult>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let (rows, highest) = (Arc::clone(&self.rows), Arc::clone(&self.highest));
    let (gate, panics) = self.take_faults();
    AsyncMockFuture::new(self.handle.clone(), gate, panics, move || {
      let mut all = rows.lock().expect("rows");
      let mut high = highest.lock().expect("high");
      let mut decisions = Vec::with_capacity(batches.len());
      for batch in batches {
        let pid = batch.persistence_id().to_owned();
        let records = batch.records().to_vec();
        let entry = all.entry(pid.clone()).or_default();
        let max_seq = records.iter().map(|r| r.sequence_nr).max().unwrap_or(0);
        entry.extend(records);
        let cur = high.entry(pid).or_insert(0);
        *cur = (*cur).max(max_seq);
        decisions.push(Ok(()));
      }
      Ok(decisions)
    })
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    let pid = read.persistence_id.to_owned();
    let (from, to, offset, max) = (read.from_sequence_nr, read.to_sequence_nr, read.raw_offset, read.max);
    let (rows, fail_after) = (Arc::clone(&self.rows), Arc::clone(&self.fail_replay_after));
    let (gate, panics) = self.take_faults();
    AsyncMockFuture::new(self.handle.clone(), gate, panics, move || {
      if max == 0 || from > to {
        return Ok(Vec::new());
      }
      let all = rows.lock().expect("rows");
      let matching: Vec<JournalRecord> = all
        .get(&pid)
        .into_iter()
        .flatten()
        .filter(|r| r.sequence_nr >= from && r.sequence_nr <= to)
        .skip(offset as usize)
        .take(max as usize)
        .cloned()
        .collect();
      if let Some(limit) = *fail_after.lock().expect("fail") {
        let bound = limit.min(max as usize).min(matching.len());
        return Err(ReplayFailure {
          prefix: matching[..bound].to_vec(),
          cause: JournalError::IoFailure("injected async replay failure".into()),
        });
      }
      Ok(matching)
    })
  }

  fn delete_messages_to<'a>(&'a mut self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let pid = persistence_id.to_owned();
    let rows = Arc::clone(&self.rows);
    let (gate, panics) = self.take_faults();
    AsyncMockFuture::new(self.handle.clone(), gate, panics, move || {
      if let Some(entries) = rows.lock().expect("rows").get_mut(&pid) {
        for rec in entries {
          if rec.sequence_nr <= to_sequence_nr {
            rec.deleted = true;
          }
        }
      }
      Ok(())
    })
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    _from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    let pid = persistence_id.to_owned();
    let highest = Arc::clone(&self.highest);
    let (gate, panics) = self.take_faults();
    AsyncMockFuture::new(self.handle.clone(), gate, panics, move || {
      Ok(highest.lock().expect("high").get(&pid).copied().unwrap_or(0))
    })
  }
}

#[derive(Clone)]
struct AsyncMockSnapshotStore {
  handle: Handle,
  snaps: Arc<Mutex<BTreeMap<String, Vec<SnapshotRecord>>>>,
}

impl AsyncMockSnapshotStore {
  fn new(handle: Handle) -> Self {
    Self { handle, snaps: Arc::new(Mutex::new(BTreeMap::new())) }
  }
}

impl SnapshotStorePort for AsyncMockSnapshotStore {
  type DeleteFuture<'a> = AsyncMockFuture<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = AsyncMockFuture<Result<(), SnapshotError>>;
  type LoadFuture<'a> = AsyncMockFuture<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = AsyncMockFuture<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let pid = persistence_id.to_owned();
    let snaps = Arc::clone(&self.snaps);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      let best = snaps
        .lock()
        .expect("snaps")
        .get(&pid)
        .into_iter()
        .flatten()
        .filter(|s| criteria.matches(s.sequence_nr, s.timestamp_millis))
        .max_by_key(|s| (s.sequence_nr, s.timestamp_millis))
        .cloned();
      Ok(best)
    })
  }

  fn save_snapshot(&mut self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let snaps = Arc::clone(&self.snaps);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      let mut map = snaps.lock().expect("snaps");
      let list = map.entry(snapshot.persistence_id.clone()).or_default();
      list.retain(|s| !(s.sequence_nr == snapshot.sequence_nr && s.timestamp_millis == snapshot.timestamp_millis));
      list.push(snapshot);
      Ok(())
    })
  }

  fn delete_snapshot<'a>(
    &'a mut self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let pid = persistence_id.to_owned();
    let snaps = Arc::clone(&self.snaps);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      if let Some(list) = snaps.lock().expect("snaps").get_mut(&pid) {
        list.retain(|s| !(s.sequence_nr == sequence_nr && timestamp_millis.is_none_or(|ts| s.timestamp_millis == ts)));
      }
      Ok(())
    })
  }

  fn delete_snapshots<'a>(
    &'a mut self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let pid = persistence_id.to_owned();
    let snaps = Arc::clone(&self.snaps);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      if let Some(list) = snaps.lock().expect("snaps").get_mut(&pid) {
        list.retain(|s| !criteria.matches(s.sequence_nr, s.timestamp_millis));
      }
      Ok(())
    })
  }
}

type DurableStateMap = BTreeMap<String, (Option<DurableStateRecord>, u64)>;

#[derive(Clone)]
struct AsyncMockDurableStateStore {
  handle: Handle,
  states: Arc<Mutex<DurableStateMap>>,
}

impl AsyncMockDurableStateStore {
  fn new(handle: Handle) -> Self {
    Self { handle, states: Arc::new(Mutex::new(BTreeMap::new())) }
  }
}

impl DurableStateStorePort for AsyncMockDurableStateStore {
  type DeleteFuture<'a> = AsyncMockFuture<Result<(), DurableStateError>>;
  type GetFuture<'a> = AsyncMockFuture<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = AsyncMockFuture<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    let pid = persistence_id.to_owned();
    let states = Arc::clone(&self.states);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      Ok(states.lock().expect("states").get(&pid).cloned().unwrap_or((None, 0)))
    })
  }

  fn upsert_object(&mut self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    let states = Arc::clone(&self.states);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      let mut map = states.lock().expect("states");
      let current = map.get(&record.persistence_id).map_or(0, |(_, rev)| *rev);
      let expected = current.saturating_add(1);
      if record.revision != expected {
        return Err(DurableStateError::RevisionConflict { expected, actual: record.revision });
      }
      map.insert(record.persistence_id.clone(), (Some(record), expected));
      Ok(())
    })
  }

  fn delete_object<'a>(
    &'a mut self,
    persistence_id: &'a str,
    expected_revision: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let pid = persistence_id.to_owned();
    let states = Arc::clone(&self.states);
    AsyncMockFuture::new(self.handle.clone(), None, false, move || {
      let mut map = states.lock().expect("states");
      let current = map.get(&pid).map_or(0, |(_, rev)| *rev);
      let expected = current.saturating_add(1);
      if let Some(actual) = expected_revision {
        if actual != expected {
          return Err(DurableStateError::RevisionConflict { expected, actual });
        }
      }
      map.insert(pid, (None, expected));
      Ok(())
    })
  }
}

struct StubReadJournal;

impl ReadJournalPort for StubReadJournal {
  type ChangesFuture<'a> = Ready<Result<Vec<ReadJournalChange>, ReadJournalError>>;
  type EventsByIdFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type EventsByTagFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type IdsFuture<'a> = Ready<Result<Vec<String>, ReadJournalError>>;

  fn persistence_ids<'a>(&'a self, _: Option<&'a str>, _: usize) -> Self::IdsFuture<'a> {
    ready(Ok(vec!["orders".into()]))
  }

  fn events_by_persistence_id<'a>(&'a self, _: &'a str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn events_by_tag<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::EventsByTagFuture<'a> {
    ready(Ok(Vec::new()))
  }

  fn durable_state_changes<'a>(&'a self, _: &'a str, _: &'a ReadJournalOffset, _: usize) -> Self::ChangesFuture<'a> {
    ready(Ok(Vec::new()))
  }
}

fn bg_runtime() -> Runtime {
  Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("tokio runtime")
}

fn plugin_id(raw: &str) -> PersistencePluginId {
  PersistencePluginId::new(raw).expect("valid plugin id")
}

fn journal_rec(pid: &str, seq: u64, writer: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8, 0xCD],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: format!("adp-{seq}"),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 100,
    tags: vec!["tag-a".into()],
    deleted: false,
  }
}

fn snap_rec(pid: &str, seq: u64, ts: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: ts,
    payload: ts.to_be_bytes().to_vec(),
    serializer_id: 7,
    manifest: "snap".into(),
  }
}

fn state_rec(pid: &str, rev: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: rev.to_le_bytes().to_vec(),
    serializer_id: 3,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: rev * 50,
  }
}

fn replay_req(pid: &str, from: u64, to: u64, max: u64) -> ReplayRead<'_> {
  ReplayRead {
    persistence_id: pid,
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: from,
    to_sequence_nr: to,
    raw_offset: 0,
    max,
  }
}

fn assert_send<F: Future + Send>(_: &F) {}

#[test]
fn async_mock_plugins_pass_full_plugin_tck_and_replay_failure_prefix() {
  let rt = bg_runtime();
  let handle = rt.handle().clone();
  for mode in TckMode::all() {
    JournalTck::run_mode(mode, || AsyncMockJournal::new(handle.clone()));
    SnapshotStoreTck::run_mode(mode, || AsyncMockSnapshotStore::new(handle.clone()));
    DurableStateStoreTck::run_mode(mode, || AsyncMockDurableStateStore::new(handle.clone()));

    let mut journal = AsyncMockJournal::new(handle.clone());
    let (r1, r2a, r2b) =
      (journal_rec("orders", 1, "wA"), journal_rec("orders", 2, "wA"), journal_rec("orders", 2, "wB"));
    let batch = JournalWriteBatch::new("orders".into(), vec![r1.clone(), r2a.clone(), r2b]).expect("batch");
    let driver = TokioDriver::new().with_timeout(dilated(Duration::from_secs(5)));
    assert_eq!(
      rt.block_on(driver.drive(journal.write_messages(vec![batch]))).expect("driver").expect("write"),
      vec![Ok(())]
    );
    journal.set_replay_failure_after(Some(2));
    let cause = JournalTck::verify_replay_failure_prefix(journal, mode, replay_req("orders", 1, 3, 2), &[r1, r2a]);
    assert!(matches!(cause, JournalError::IoFailure(_)), "expected IoFailure, got {cause:?}");
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_driver_awaits_direct_gat_futures_as_send_and_dispatches_registry_plugins() {
  let handle = Handle::current();
  let (j_id, s_id, d_id, rj_id, missing) = (
    plugin_id("tokio.journal"),
    plugin_id("tokio.snapshot"),
    plugin_id("tokio.durable"),
    plugin_id("tokio.read-journal"),
    plugin_id("tokio.missing"),
  );
  let driver = TokioDriver::new().with_timeout(dilated(Duration::from_secs(5)));
  assert_eq!(driver.timeout(), Some(dilated(Duration::from_secs(5))));

  let mut direct_journal = AsyncMockJournal::new(handle.clone());
  let mut direct_snaps = AsyncMockSnapshotStore::new(handle.clone());
  let mut direct_states = AsyncMockDurableStateStore::new(handle.clone());
  for (pid, seq) in [("orders", 1u64), ("ledger", 1)] {
    let b = JournalWriteBatch::new(pid.into(), vec![journal_rec(pid, seq, "w1")]).expect("batch");
    let write_fut = direct_journal.write_messages(vec![b]);
    assert_send(&write_fut);
    assert_eq!(driver.drive(write_fut).await.expect("drive").expect("write"), vec![Ok(())]);
    let replay_fut = direct_journal.replay_messages(replay_req(pid, 1, seq, 4));
    assert_send(&replay_fut);
    assert_eq!(driver.drive(replay_fut).await.expect("drive").expect("replay").len(), 1);
    driver.drive(direct_snaps.save_snapshot(snap_rec(pid, seq, 10))).await.expect("drive").expect("save");
    assert!(driver
      .drive(direct_snaps.load_snapshot(pid, SnapshotSelection::latest()))
      .await
      .expect("drive")
      .expect("load")
      .is_some());
    driver.drive(direct_states.upsert_object(state_rec(pid, seq, "t1"))).await.expect("drive").expect("upsert");
    assert_eq!(driver.drive(direct_states.get_object(pid)).await.expect("drive").expect("get").1, seq);
  }

  let mut reg = TokioPluginRegistry::new();
  reg.register_journal(j_id.clone(), AsyncMockJournal::new(handle.clone()));
  reg.set_default_journal(j_id.clone());
  reg.register_snapshot_store(s_id.clone(), AsyncMockSnapshotStore::new(handle.clone()));
  reg.set_default_snapshot_store(s_id.clone());
  reg.register_durable_state_store(d_id.clone(), AsyncMockDurableStateStore::new(handle.clone()));
  reg.set_default_durable_state_store(d_id.clone());
  reg.register_read_journal(rj_id.clone(), StubReadJournal);
  reg.set_default_read_journal(rj_id.clone());
  assert_eq!(
    (
      reg.default_journal_id(),
      reg.default_snapshot_store_id(),
      reg.default_durable_state_store_id(),
      reg.default_read_journal_id()
    ),
    (Some(&j_id), Some(&s_id), Some(&d_id), Some(&rj_id))
  );

  let batch = JournalWriteBatch::new("orders".into(), vec![journal_rec("orders", 1, "w1")]).expect("batch");
  assert_eq!(
    driver
      .drive_journal(&mut reg, None, |j| j.write_messages_erased(vec![batch]))
      .await
      .expect("drive")
      .expect("write"),
    vec![Ok(())]
  );
  assert_eq!(
    driver
      .drive_journal_replay(&mut reg, Some(&j_id), |j| j.replay_messages_erased(replay_req("orders", 1, 1, 2)))
      .await
      .expect("drive")
      .expect("replay")
      .len(),
    1
  );
  driver
    .drive_snapshot_store(&mut reg, None, |s| s.save_snapshot_erased(snap_rec("orders", 1, 9)))
    .await
    .expect("drive")
    .expect("save");
  driver
    .drive_durable_state_store(&mut reg, None, |s| s.upsert_object_erased(state_rec("orders", 1, "v1")))
    .await
    .expect("drive")
    .expect("upsert");
  assert_eq!(
    driver.drive_read_journal(&reg, None, |r| r.persistence_ids_erased(None, 10)).await.expect("drive").expect("ids"),
    vec!["orders".to_owned()]
  );

  assert!(matches!(
    driver.drive_journal(&mut reg, Some(&missing), |j| j.write_messages_erased(Vec::new())).await.expect("drive"),
    Err(JournalError::Unavailable(_))
  ));
  assert!(
    matches!(driver.drive_journal_replay(&mut reg, Some(&missing), |j| j.replay_messages_erased(replay_req("o", 1, 1, 2))).await.expect("drive"), Err(err) if matches!(err.cause, JournalError::Unavailable(_)))
  );
  assert!(matches!(
    driver
      .drive_snapshot_store(&mut reg, Some(&missing), |s| s.load_snapshot_erased("o", SnapshotSelection::latest()))
      .await
      .expect("drive"),
    Err(SnapshotError::Unavailable(_))
  ));
  assert!(matches!(
    driver.drive_durable_state_store(&mut reg, Some(&missing), |s| s.get_object_erased("o")).await.expect("drive"),
    Err(DurableStateError::Unavailable(_))
  ));
  assert!(matches!(
    driver.drive_read_journal(&reg, Some(&missing), |r| r.persistence_ids_erased(None, 1)).await.expect("drive"),
    Err(ReadJournalError::Unavailable(_))
  ));

  assert_eq!(
    driver.drive_with_timeout(ready(42u8), Duration::ZERO).await,
    Ok(42),
    "immediately ready future must complete even with Duration::ZERO"
  );
  assert_eq!(
    TokioDriver::new().with_timeout(Duration::ZERO).drive(ready(7u8)).await,
    Ok(7),
    "default Duration::ZERO timeout must allow immediately ready future to complete"
  );
  assert_eq!(driver.drive_with_timeout(pending::<()>(), Duration::ZERO).await, Err(TokioDriverError::TimedOut));
  assert_eq!(
    driver.drive_with_timeout(pending::<()>(), dilated(Duration::from_millis(15))).await,
    Err(TokioDriverError::TimedOut)
  );
  let shutdown = TokioDriverShutdown::new();
  let sd_driver = TokioDriver::new().with_shutdown(shutdown.clone());
  assert!(!sd_driver.shutdown_handle().is_triggered());
  let trigger = shutdown.clone();
  let releaser = tokio::spawn(async move {
    sleep(dilated(Duration::from_millis(10))).await;
    trigger.trigger();
  });
  assert_eq!(sd_driver.drive(pending::<()>()).await, Err(TokioDriverError::Shutdown));
  releaser.await.expect("join");
  assert!(shutdown.is_triggered());
  assert_eq!(sd_driver.drive(ready(1u8)).await, Err(TokioDriverError::Shutdown));
  assert_eq!(sd_driver.drive_with_timeout(ready(1u8), Duration::ZERO).await, Err(TokioDriverError::Shutdown));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn armed_panic_hits_the_next_request_and_not_a_detached_job_released_later() {
  let limit = dilated(Duration::from_secs(5));
  let journal = AsyncMockJournal::new(Handle::current());
  let gate = Arc::new(Notify::new());
  journal.arm_gate(Arc::clone(&gate));
  let earlier = tokio::spawn(journal.read_highest_sequence_nr("orders", 0));

  journal.arm_panic();
  gate.notify_one();
  let outcome = timeout(limit, earlier).await.expect("wait");
  assert_eq!(outcome.expect("the earlier request must not consume the panic"), Ok(0));

  let next = tokio::spawn(journal.read_highest_sequence_nr("orders", 0));
  let outcome = timeout(limit, next).await.expect("wait");
  assert!(outcome.expect_err("the next request must panic").is_panic());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_task_supervisor_proves_single_terminal_result_and_fences_stale_replies() {
  let handle = Handle::current();
  let limit = dilated(Duration::from_secs(5));
  for round in 1u64..=2 {
    let journal = AsyncMockJournal::new(handle.clone());
    let mut reg = TokioPluginRegistry::new();
    let (j_id, s_id, d_id) = (plugin_id("sup.j"), plugin_id("sup.s"), plugin_id("sup.d"));
    reg.register_journal(j_id.clone(), journal.clone());
    reg.set_default_journal(j_id.clone());
    reg.register_snapshot_store(s_id.clone(), AsyncMockSnapshotStore::new(handle.clone()));
    reg.set_default_snapshot_store(s_id.clone());
    reg.register_durable_state_store(d_id.clone(), AsyncMockDurableStateStore::new(handle.clone()));
    reg.set_default_durable_state_store(d_id.clone());

    let shutdown = TokioDriverShutdown::new();
    let driver = TokioDriver::new().with_shutdown(shutdown.clone()).with_timeout(limit);
    let mut sup = TokioTaskSupervisor::new(reg, driver);
    assert_eq!(sup.session_id(), 1);
    assert_eq!(sup.driver().timeout(), Some(limit));

    let pid = format!("orders-{round}");
    let batch = JournalWriteBatch::new(pid.clone(), vec![journal_rec(&pid, 1, "w1")]).expect("batch");
    let (s1, r1) = sup.spawn_request(TokioPersistenceRequest::WriteMessages { plugin_id: None, batches: vec![batch] });
    assert_eq!((s1, sup.in_flight_count()), (1, 1));
    let reply = timeout(limit, sup.recv_reply()).await.expect("wait").expect("reply");
    assert_eq!((reply.session_id, reply.request_id, sup.in_flight_count()), (1, r1, 0));
    assert_eq!(reply.outcome, Ok(TokioPersistenceResponse::WriteMessages(Ok(vec![Ok(())]))));
    assert!(sup.accept_reply(reply).is_none(), "duplicate completion must be rejected");

    let cmd = PersistenceCommand::ReadHighestSequenceNr {
      session_id: 1,
      batch_id: 1,
      persistence_id: pid.clone(),
      from_sequence_nr: 0,
    };
    let req = TokioPersistenceRequest::from_command(cmd, Some(j_id.clone()), Some(s_id.clone())).expect("req");
    assert!(TokioPersistenceRequest::from_command(PersistenceCommand::StopActor, None, None).is_none());
    sup.spawn_request(req);
    let high = timeout(limit, sup.recv_reply()).await.expect("wait").expect("reply");
    assert_eq!(high.outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(1))));

    // Cancel supervision -> single terminal Cancelled reply
    let cancel_gate = Arc::new(Notify::new());
    journal.arm_gate(Arc::clone(&cancel_gate));
    let (_, cancel_id) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
      plugin_id: None,
      persistence_id: pid.clone(),
      from_sequence_nr: 0,
    });
    // Cancelling does not wait for the worker, so a worker still creating its future could take
    // the panic armed below.
    timeout(limit, journal.gate_taken.notified()).await.expect("the request took its gate");
    assert!(sup.cancel(cancel_id));
    let cancelled = timeout(limit, sup.recv_reply()).await.expect("wait").expect("cancelled");
    assert_eq!(cancelled.outcome, Err(TokioDriverError::Cancelled));
    journal.clear_gate();
    cancel_gate.notify_one();
    assert_eq!(sup.in_flight_count(), 0);
    assert!(!sup.cancel(cancel_id));

    // Panic supervision -> single terminal Panicked reply without poisoning registry
    journal.arm_panic();
    let (_, panic_id) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
      plugin_id: None,
      persistence_id: pid.clone(),
      from_sequence_nr: 0,
    });
    let panicked = timeout(limit, sup.recv_reply()).await.expect("wait").expect("panicked");
    assert_eq!((panicked.request_id, panicked.outcome), (panic_id, Err(TokioDriverError::Panicked)));

    // Timeout supervision -> single terminal TimedOut reply
    let timeout_gate = Arc::new(Notify::new());
    journal.arm_gate(Arc::clone(&timeout_gate));
    let (_, to_id) = sup.spawn_request_with_timeout(
      TokioPersistenceRequest::ReadHighestSequenceNr {
        plugin_id: None,
        persistence_id: pid.clone(),
        from_sequence_nr: 0,
      },
      dilated(Duration::from_millis(20)),
    );
    let timed_out = timeout(limit, sup.recv_reply()).await.expect("wait").expect("timed_out");
    assert_eq!((timed_out.request_id, timed_out.outcome), (to_id, Err(TokioDriverError::TimedOut)));
    journal.clear_gate();
    timeout_gate.notify_one();

    // Restart + stale reply fencing
    let stale_gate = Arc::new(Notify::new());
    journal.arm_gate(Arc::clone(&stale_gate));
    let stale_batch = JournalWriteBatch::new(pid.clone(), vec![journal_rec(&pid, 2, "w1")]).expect("batch");
    let (old_session, old_req) =
      sup.spawn_request(TokioPersistenceRequest::WriteMessages { plugin_id: None, batches: vec![stale_batch] });
    assert_eq!(sup.restart(), old_session + 1);
    stale_gate.notify_one();
    let raw_stale: TokioTaskReply = timeout(limit, sup.recv_raw()).await.expect("wait").expect("raw stale");
    journal.clear_gate();
    assert_eq!((raw_stale.session_id, raw_stale.request_id), (old_session, old_req));
    assert!(sup.accept_reply(raw_stale).is_none(), "stale reply after restart must be rejected");

    // Snapshot & durable state requests in restarted session succeed cleanly
    sup.spawn_request(TokioPersistenceRequest::SaveSnapshot { plugin_id: None, snapshot: snap_rec(&pid, 1, 10) });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("save").outcome,
      Ok(TokioPersistenceResponse::SaveSnapshot(Ok(())))
    );
    sup.spawn_request(TokioPersistenceRequest::LoadSnapshot {
      plugin_id: None,
      persistence_id: pid.clone(),
      selection: SnapshotSelection::latest(),
    });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("load").outcome,
      Ok(TokioPersistenceResponse::LoadSnapshot(Ok(Some(snap_rec(&pid, 1, 10)))))
    );
    sup.spawn_request(TokioPersistenceRequest::DeleteSnapshot {
      plugin_id: None,
      persistence_id: pid.clone(),
      sequence_nr: 1,
      timestamp_millis: Some(10),
    });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("del1").outcome,
      Ok(TokioPersistenceResponse::DeleteSnapshot(Ok(())))
    );
    sup.spawn_request(TokioPersistenceRequest::DeleteSnapshots {
      plugin_id: None,
      persistence_id: pid.clone(),
      selection: SnapshotSelection::latest(),
    });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("delm").outcome,
      Ok(TokioPersistenceResponse::DeleteSnapshots(Ok(())))
    );
    sup.spawn_request(TokioPersistenceRequest::UpsertObject { plugin_id: None, record: state_rec(&pid, 1, "t") });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("up").outcome,
      Ok(TokioPersistenceResponse::UpsertObject(Ok(())))
    );
    sup.spawn_request(TokioPersistenceRequest::GetObject { plugin_id: None, persistence_id: pid.clone() });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("get").outcome,
      Ok(TokioPersistenceResponse::GetObject(Ok((Some(state_rec(&pid, 1, "t")), 1))))
    );
    sup.spawn_request(TokioPersistenceRequest::DeleteObject {
      plugin_id: None,
      persistence_id: pid.clone(),
      expected_revision: Some(2),
    });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("delo").outcome,
      Ok(TokioPersistenceResponse::DeleteObject(Ok(())))
    );
    sup.spawn_request(TokioPersistenceRequest::DeleteMessagesTo {
      plugin_id: None,
      persistence_id: pid.clone(),
      to_sequence_nr: 1,
    });
    assert_eq!(
      timeout(limit, sup.recv_reply()).await.expect("wait").expect("delj").outcome,
      Ok(TokioPersistenceResponse::DeleteMessagesTo(Ok(())))
    );

    // Shutdown supervision -> single terminal Shutdown reply
    let sd_gate = Arc::new(Notify::new());
    journal.arm_gate(Arc::clone(&sd_gate));
    let (_, sd_id) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
      plugin_id: None,
      persistence_id: pid.clone(),
      from_sequence_nr: 0,
    });
    shutdown.trigger();
    let sd_reply = timeout(limit, sup.recv_reply()).await.expect("wait").expect("shutdown");
    journal.clear_gate();
    sd_gate.notify_one();
    assert_eq!((sd_reply.request_id, sd_reply.outcome), (sd_id, Err(TokioDriverError::Shutdown)));
    let (_, post_sd_id) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
      plugin_id: None,
      persistence_id: pid,
      from_sequence_nr: 0,
    });
    let post_sd = timeout(limit, sup.recv_reply()).await.expect("wait").expect("post shutdown");
    assert_eq!((post_sd.request_id, post_sd.outcome), (post_sd_id, Err(TokioDriverError::Shutdown)));
  }
}
