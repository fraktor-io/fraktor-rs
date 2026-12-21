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

//! Plugin TCK, third-party wrapper, registry, fault-injection, wake gate, and time dilation specs.

use std::{
  future::{ready, Future, Ready},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::{pin, Pin},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Condvar, Mutex,
  },
  task::{Context, Poll, Wake, Waker},
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use fraktor_persistence_testkit::{
  dilated,
  fault::{DurableStateFault, JournalFault, SnapshotFault, WakeGate},
  memory::{
    InMemoryDurableStateStore, InMemoryJournal, InMemoryPluginRegistry, InMemorySnapshotStore, PendingPortFuture,
  },
  tck::{DurableStateStoreTck, JournalTck, SnapshotStoreTck, TckMode},
  test_time_factor,
};

#[derive(Default)]
struct WakeCount(AtomicUsize);
impl Wake for WakeCount {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Release);
  }
}

struct ThirdPartyJournal(InMemoryJournal);
impl JournalPort for ThirdPartyJournal {
  type WriteFuture<'a> = PendingPortFuture<'a, WriteResult>;
  type ReplayFuture<'a> = PendingPortFuture<'a, ReplayResult>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = PendingPortFuture<'a, Result<u64, JournalError>>;
  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.0.write_messages(batches)
  }
  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    self.0.replay_messages(read)
  }
  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    self.0.delete_messages_to(pid, to)
  }
  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    self.0.read_highest_sequence_nr(pid, from)
  }
}

struct StubReadJournal;
impl ReadJournalPort for StubReadJournal {
  type IdsFuture<'a> = Ready<Result<Vec<String>, ReadJournalError>>;
  type EventsByIdFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type EventsByTagFuture<'a> = Ready<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>;
  type ChangesFuture<'a> = Ready<Result<Vec<ReadJournalChange>, ReadJournalError>>;
  fn persistence_ids<'a>(&'a self, _: Option<&'a str>, _: usize) -> Self::IdsFuture<'a> {
    ready(Ok(Vec::new()))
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

fn sync_run<F: PortFuture>(fut: F) -> F::Output {
  drive(fut, Waker::noop(), || Ok::<(), ()>(())).unwrap()
}

fn record(pid: &str, seq: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: "w1".into(),
    timestamp_millis: seq * 10,
    tags: Vec::new(),
    deleted: false,
  }
}

#[test]
fn in_memory_plugins_pass_full_tck_across_immediate_deferred_and_short_reads() {
  for polls in [0usize, 1, 2] {
    JournalTck::run(|| {
      let j = InMemoryJournal::new().with_pending_polls(polls);
      j.set_short_read_limit(NonZeroUsize::new(1));
      j
    });
    SnapshotStoreTck::run(|| InMemorySnapshotStore::new().with_pending_polls(polls));
    DurableStateStoreTck::run(|| InMemoryDurableStateStore::new().with_pending_polls(polls));
    assert!(polls <= 2);
  }
  JournalTck::run(|| ThirdPartyJournal(InMemoryJournal::new().with_pending_polls(1)));
}

#[test]
fn replay_failure_prefix_precedes_cause_and_respects_max_bound_across_all_modes() {
  for mode in TckMode::all() {
    let mut journal = InMemoryJournal::new().with_pending_polls(1);
    let rows = vec![record("p1", 1), record("p1", 2), record("p1", 3)];
    let batch = JournalWriteBatch::new("p1".into(), rows.clone()).unwrap();
    let waker = Waker::from(Arc::new(WakeCount::default()));
    assert_eq!(drive(journal.write_messages(vec![batch]), &waker, || Ok::<(), ()>(())).unwrap(), Ok(vec![Ok(())]));
    assert_eq!(journal.raw_record_count("p1"), 3);

    journal.inject_fault(JournalFault::ReplayFailAfter { prefix_len: 5, cause: JournalError::IoFailure("io".into()) });
    let read = ReplayRead {
      persistence_id: "p1",
      session_id: 1,
      batch_id: 1,
      from_sequence_nr: 1,
      to_sequence_nr: 3,
      raw_offset: 0,
      max: 2,
    };
    let cause = JournalTck::verify_replay_failure_prefix(journal, mode, read, &rows[..2]);
    assert_eq!(cause, JournalError::IoFailure("io".into()));
    assert_eq!(mode.uses_registry(), matches!(mode, TckMode::RegistrySync | TckMode::RegistryAsync));
    assert_eq!(mode.uses_async_await(), matches!(mode, TckMode::DirectAsync | TckMode::RegistryAsync));
  }
}

#[test]
fn registry_fault_injection_wake_gate_and_time_dilation_behave_deterministically() {
  assert!(test_time_factor() >= 1.0);
  for ms in [0u64, 10, 250] {
    let base = Duration::from_millis(ms);
    assert!(dilated(base) >= base);
  }
  let mut reg = InMemoryPluginRegistry::new();
  let (jid, sid, did, rid) = (
    PersistencePluginId::new("m.j").unwrap(),
    PersistencePluginId::new("m.s").unwrap(),
    PersistencePluginId::new("m.d").unwrap(),
    PersistencePluginId::new("m.r").unwrap(),
  );
  reg.register_journal(jid.clone(), InMemoryJournal::new());
  reg.register_snapshot_store(sid.clone(), InMemorySnapshotStore::new());
  reg.register_durable_state_store(did.clone(), InMemoryDurableStateStore::new());
  reg.register_read_journal(rid.clone(), StubReadJournal);
  reg.set_default_journal(jid.clone());
  reg.set_default_snapshot_store(sid.clone());
  reg.set_default_durable_state_store(did.clone());
  reg.set_default_read_journal(rid.clone());
  assert_eq!(
    (
      reg.default_journal_id(),
      reg.default_snapshot_store_id(),
      reg.default_durable_state_store_id(),
      reg.default_read_journal_id()
    ),
    (Some(&jid), Some(&sid), Some(&did), Some(&rid))
  );
  assert!(reg.read_journal(&rid).is_some());

  let mut snaps = InMemorySnapshotStore::new();
  snaps.set_pending_polls(0);
  let gate = WakeGate::new();
  snaps.arm_gate(gate.clone());
  snaps.inject_fault(SnapshotFault::LoadFail(SnapshotError::IoFailure("load".into())));
  let wakes = Arc::new(WakeCount::default());
  let waker = Waker::from(Arc::clone(&wakes));
  let mut cx = Context::from_waker(&waker);
  {
    let mut fut = pin!(snaps.load_snapshot("p1", SnapshotSelection::latest()));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate.is_parked() && gate.pending_polls() == 1 && wakes.0.load(Ordering::Acquire) == 0);
    gate.release();
    assert_eq!((gate.wakes_sent(), wakes.0.load(Ordering::Acquire)), (1, 1));
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Err(SnapshotError::IoFailure("load".into()))));
  }
  assert_eq!(snaps.snapshot_count("p1"), 0);
  let snap = SnapshotRecord {
    persistence_id: "p1".into(),
    sequence_nr: 1,
    timestamp_millis: 1,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
  };
  snaps.inject_fault(SnapshotFault::SaveFail(SnapshotError::IoFailure("s".into())));
  assert_eq!(sync_run(snaps.save_snapshot(snap)), Err(SnapshotError::IoFailure("s".into())));
  snaps.inject_fault(SnapshotFault::DeleteFail(SnapshotError::IoFailure("d1".into())));
  assert_eq!(sync_run(snaps.delete_snapshot("p1", 1, None)), Err(SnapshotError::IoFailure("d1".into())));
  snaps.inject_fault(SnapshotFault::DeleteManyFail(SnapshotError::IoFailure("d2".into())));
  assert_eq!(
    sync_run(snaps.delete_snapshots("p1", SnapshotSelection::latest())),
    Err(SnapshotError::IoFailure("d2".into()))
  );

  let mut ds = InMemoryDurableStateStore::new();
  ds.set_pending_polls(0);
  ds.inject_fault(DurableStateFault::GetFail(DurableStateError::Unavailable("g".into())));
  assert_eq!(sync_run(ds.get_object("s1")), Err(DurableStateError::Unavailable("g".into())));
  let rec = DurableStateRecord {
    persistence_id: "s1".into(),
    revision: 1,
    payload: vec![1],
    serializer_id: 1,
    manifest: String::new(),
    tag: "t".into(),
    timestamp_millis: 1,
  };
  ds.inject_fault(DurableStateFault::UpsertFail(DurableStateError::IoFailure("u".into())));
  assert_eq!(sync_run(ds.upsert_object(rec)), Err(DurableStateError::IoFailure("u".into())));
  ds.inject_fault(DurableStateFault::DeleteFail(DurableStateError::IoFailure("d".into())));
  assert_eq!(sync_run(ds.delete_object("s1", None)), Err(DurableStateError::IoFailure("d".into())));
  assert_eq!(ds.stored_revision("s1"), 0);

  let mut j = InMemoryJournal::new();
  j.set_pending_polls(0);
  j.inject_fault(JournalFault::ReadHighestFail(JournalError::Unavailable("h".into())));
  assert_eq!(sync_run(j.read_highest_sequence_nr("p1", 0)), Err(JournalError::Unavailable("h".into())));
  j.inject_fault(JournalFault::DeleteFail(JournalError::IoFailure("d".into())));
  assert_eq!(sync_run(j.delete_messages_to("p1", 1)), Err(JournalError::IoFailure("d".into())));
}

struct AsyncWakeFuture<'a, T> {
  inner: PendingPortFuture<'a, T>,
  tx: mpsc::Sender<(Arc<AtomicBool>, Waker)>,
  ready: Arc<AtomicBool>,
  scheduled: bool,
}

impl<T> Future for AsyncWakeFuture<'_, T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if !this.ready.load(Ordering::Acquire) {
      if !this.scheduled {
        this.scheduled = true;
        this.tx.send((Arc::clone(&this.ready), cx.waker().clone())).expect("async wake worker alive");
      }
      return Poll::Pending;
    }
    Pin::new(&mut this.inner).poll(cx)
  }
}

struct AsyncWakeJournal {
  inner: InMemoryJournal,
  tx: Option<mpsc::Sender<(Arc<AtomicBool>, Waker)>>,
  worker: Option<JoinHandle<()>>,
}

impl AsyncWakeJournal {
  fn new(wakes: Arc<AtomicUsize>) -> Self {
    let (tx, rx) = mpsc::channel::<(Arc<AtomicBool>, Waker)>();
    let worker = thread::spawn(move || {
      let delay_lock = Mutex::new(false);
      let delay_cv = Condvar::new();
      while let Ok((ready, waker)) = rx.recv() {
        let guard = delay_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (_guard, _timeout) = delay_cv
          .wait_timeout(guard, dilated(Duration::from_millis(1)))
          .unwrap_or_else(|poisoned| poisoned.into_inner());
        ready.store(true, Ordering::Release);
        wakes.fetch_add(1, Ordering::Release);
        waker.wake();
      }
    });
    Self { inner: InMemoryJournal::new(), tx: Some(tx), worker: Some(worker) }
  }

  fn wrap<'a, T>(&self, inner: PendingPortFuture<'a, T>) -> AsyncWakeFuture<'a, T> {
    AsyncWakeFuture {
      inner,
      tx: self.tx.as_ref().expect("worker active").clone(),
      ready: Arc::new(AtomicBool::new(false)),
      scheduled: false,
    }
  }
}

impl Drop for AsyncWakeJournal {
  fn drop(&mut self) {
    drop(self.tx.take());
    if let Some(handle) = self.worker.take() {
      handle.join().expect("async wake worker panicked");
    }
  }
}

impl JournalPort for AsyncWakeJournal {
  type WriteFuture<'a> = AsyncWakeFuture<'a, WriteResult>;
  type ReplayFuture<'a> = AsyncWakeFuture<'a, ReplayResult>;
  type DeleteFuture<'a> = AsyncWakeFuture<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = AsyncWakeFuture<'a, Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let tx = self.tx.as_ref().expect("worker active").clone();
    AsyncWakeFuture {
      inner: self.inner.write_messages(batches),
      tx,
      ready: Arc::new(AtomicBool::new(false)),
      scheduled: false,
    }
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    self.wrap(self.inner.replay_messages(read))
  }

  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    let tx = self.tx.as_ref().expect("worker active").clone();
    AsyncWakeFuture {
      inner: self.inner.delete_messages_to(pid, to),
      tx,
      ready: Arc::new(AtomicBool::new(false)),
      scheduled: false,
    }
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    self.wrap(self.inner.read_highest_sequence_nr(pid, from))
  }
}

struct ExtraWakeFuture<F>(F);

impl<F: Future + Unpin> Future for ExtraWakeFuture<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let inner = Pin::new(&mut self.get_mut().0);
    let result = inner.poll(cx);
    cx.waker().wake_by_ref();
    result
  }
}

struct ExtraWakeJournal(InMemoryJournal);

impl JournalPort for ExtraWakeJournal {
  type WriteFuture<'a> = ExtraWakeFuture<PendingPortFuture<'a, WriteResult>>;
  type ReplayFuture<'a> = ExtraWakeFuture<PendingPortFuture<'a, ReplayResult>>;
  type DeleteFuture<'a> = ExtraWakeFuture<PendingPortFuture<'a, Result<(), JournalError>>>;
  type HighestSeqNrFuture<'a> = ExtraWakeFuture<PendingPortFuture<'a, Result<u64, JournalError>>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ExtraWakeFuture(self.0.write_messages(batches))
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    ExtraWakeFuture(self.0.replay_messages(read))
  }

  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    ExtraWakeFuture(self.0.delete_messages_to(pid, to))
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    ExtraWakeFuture(self.0.read_highest_sequence_nr(pid, from))
  }
}

struct IgnoringOffsetJournal(InMemoryJournal);

impl JournalPort for IgnoringOffsetJournal {
  type WriteFuture<'a> = PendingPortFuture<'a, WriteResult>;
  type ReplayFuture<'a> = PendingPortFuture<'a, ReplayResult>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = PendingPortFuture<'a, Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.0.write_messages(batches)
  }

  fn replay_messages<'a>(&'a self, mut read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    if read.max == 1 {
      read.raw_offset = 0;
    }
    self.0.replay_messages(read)
  }

  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    self.0.delete_messages_to(pid, to)
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    self.0.read_highest_sequence_nr(pid, from)
  }
}

#[test]
fn tck_driver_accepts_asynchronous_wakes_after_pending_poll() {
  let wakes = Arc::new(AtomicUsize::new(0));
  JournalTck::run(|| AsyncWakeJournal::new(Arc::clone(&wakes)));
  assert!(wakes.load(Ordering::Acquire) > 0);
}

#[test]
fn tck_async_modes_accept_legal_extra_wakes_on_completion() {
  JournalTck::run(|| ExtraWakeJournal(InMemoryJournal::new().with_pending_polls(1)));
}

#[test]
fn journal_tck_fails_fast_when_replay_ignores_raw_offset() {
  let err = catch_unwind(AssertUnwindSafe(|| {
    JournalTck::run_mode(TckMode::DirectSync, || IgnoringOffsetJournal(InMemoryJournal::new()));
  }))
  .expect_err("journal ignoring raw_offset must fail pagination bound instead of hanging");
  let message = err
    .downcast_ref::<String>()
    .map(String::as_str)
    .or_else(|| err.downcast_ref::<&str>().copied())
    .unwrap_or_default();
  assert!(message.contains("raw_offset"), "unexpected panic message: {message}");
}

#[test]
fn in_memory_journal_short_read_limit_prevents_zero_cap_early_termination() {
  let mut journal = InMemoryJournal::new();
  let rows = vec![record("sr", 1), record("sr", 2), record("sr", 3)];
  let batch = JournalWriteBatch::new("sr".into(), rows).unwrap();
  assert_eq!(sync_run(journal.write_messages(vec![batch])), Ok(vec![Ok(())]));

  journal.set_short_read_limit(NonZeroUsize::new(0));
  let full = sync_run(journal.replay_messages(ReplayRead {
    persistence_id: "sr",
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: 1,
    to_sequence_nr: 3,
    raw_offset: 0,
    max: 10,
  }))
  .unwrap();
  assert_eq!(full.iter().map(|r| r.sequence_nr).collect::<Vec<_>>(), vec![1, 2, 3]);

  journal.set_short_read_limit(NonZeroUsize::new(2));
  let page1 = sync_run(journal.replay_messages(ReplayRead {
    persistence_id: "sr",
    session_id: 1,
    batch_id: 2,
    from_sequence_nr: 1,
    to_sequence_nr: 3,
    raw_offset: 0,
    max: 10,
  }))
  .unwrap();
  let page2 = sync_run(journal.replay_messages(ReplayRead {
    persistence_id: "sr",
    session_id: 1,
    batch_id: 3,
    from_sequence_nr: 1,
    to_sequence_nr: 3,
    raw_offset: 2,
    max: 10,
  }))
  .unwrap();
  let page3 = sync_run(journal.replay_messages(ReplayRead {
    persistence_id: "sr",
    session_id: 1,
    batch_id: 4,
    from_sequence_nr: 1,
    to_sequence_nr: 3,
    raw_offset: 3,
    max: 10,
  }))
  .unwrap();
  assert_eq!(page1.iter().map(|r| r.sequence_nr).collect::<Vec<_>>(), vec![1, 2]);
  assert_eq!(page2.iter().map(|r| r.sequence_nr).collect::<Vec<_>>(), vec![3]);
  assert!(page3.is_empty());
}
