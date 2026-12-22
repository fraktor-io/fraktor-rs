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

//! Regression specs for overlapping `WakeGate` waiters, cancellation cleanup,
//! `dilated` overflow saturation, unbounded poll counts within deadline, and
//! full-record replay verification in `JournalTck`.

use std::{
  env,
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::{pin, Pin},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  snapshot::{SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_testkit::{
  dilated,
  fault::WakeGate,
  memory::{InMemoryJournal, InMemorySnapshotStore, PendingPortFuture},
  tck::{JournalTck, TckMode},
  test_time_factor,
};

#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl Wake for WakeCounter {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Release);
  }
}

fn waker_pair() -> (Arc<WakeCounter>, Waker) {
  let counter = Arc::new(WakeCounter::default());
  let waker = Waker::from(Arc::clone(&counter));
  (counter, waker)
}

type RecordCorruptor = fn(&mut JournalRecord);

struct ReentrantDropWake {
  gate: WakeGate,
  wakes: Arc<AtomicUsize>,
  drops: Arc<AtomicUsize>,
}

impl Wake for ReentrantDropWake {
  fn wake(self: Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::Release);
  }
}

impl Drop for ReentrantDropWake {
  fn drop(&mut self) {
    let _parked = self.gate.is_parked();
    self.drops.fetch_add(1, Ordering::Release);
  }
}

struct CorruptingReplayFuture<'a> {
  inner: PendingPortFuture<'a, ReplayResult>,
  corrupt: RecordCorruptor,
}

impl Future for CorruptingReplayFuture<'_> {
  type Output = ReplayResult;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match Pin::new(&mut this.inner).poll(cx) {
      | Poll::Pending => Poll::Pending,
      | Poll::Ready(Ok(mut rows)) => {
        for row in &mut rows {
          (this.corrupt)(row);
        }
        Poll::Ready(Ok(rows))
      },
      | Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
    }
  }
}

struct CorruptingJournal {
  inner: InMemoryJournal,
  corrupt: RecordCorruptor,
}

impl JournalPort for CorruptingJournal {
  type WriteFuture<'a> = PendingPortFuture<'a, WriteResult>;
  type ReplayFuture<'a> = CorruptingReplayFuture<'a>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = PendingPortFuture<'a, Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.inner.write_messages(batches)
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    CorruptingReplayFuture { inner: self.inner.replay_messages(read), corrupt: self.corrupt }
  }

  fn delete_messages_to<'a>(&'a mut self, pid: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    self.inner.delete_messages_to(pid, to)
  }

  fn read_highest_sequence_nr<'a>(&'a self, pid: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    self.inner.read_highest_sequence_nr(pid, from)
  }
}

#[test]
fn wake_gate_wakes_all_overlapping_waiters_and_replaces_waker_when_one_future_moves() {
  let snaps = InMemorySnapshotStore::new();
  let gate = WakeGate::new();
  snaps.arm_gate(gate.clone());
  snaps.arm_gate(gate.clone());

  let (wakes_a_old, waker_a_old) = waker_pair();
  let (wakes_a_new, waker_a_new) = waker_pair();
  let (wakes_b, waker_b) = waker_pair();
  let mut cx_a_old = Context::from_waker(&waker_a_old);
  let mut cx_a_new = Context::from_waker(&waker_a_new);
  let mut cx_b = Context::from_waker(&waker_b);

  let mut fut_a = pin!(snaps.load_snapshot("p-overlap", SnapshotSelection::latest()));
  let mut fut_b = pin!(snaps.load_snapshot("p-overlap", SnapshotSelection::latest()));

  assert!(matches!(fut_a.as_mut().poll(&mut cx_a_old), Poll::Pending));
  assert!(matches!(fut_b.as_mut().poll(&mut cx_b), Poll::Pending));
  assert!(gate.is_parked());
  assert_eq!(gate.pending_polls(), 2);

  assert!(matches!(fut_a.as_mut().poll(&mut cx_a_new), Poll::Pending));
  assert_eq!(gate.pending_polls(), 3);

  gate.release();
  assert_eq!(gate.wakes_sent(), 2);
  assert_eq!(wakes_a_old.0.load(Ordering::Acquire), 0);
  assert_eq!(wakes_a_new.0.load(Ordering::Acquire), 1);
  assert_eq!(wakes_b.0.load(Ordering::Acquire), 1);

  assert_eq!(fut_a.as_mut().poll(&mut cx_a_new), Poll::Ready(Ok(None)));
  assert_eq!(fut_b.as_mut().poll(&mut cx_b), Poll::Ready(Ok(None)));
}

#[test]
fn dropping_parked_future_removes_only_its_own_gate_registration_without_lock_reentrancy() {
  let snaps = InMemorySnapshotStore::new();
  let single_gate = WakeGate::new();
  snaps.arm_gate(single_gate.clone());

  let wakes = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let reentrant_waker = Waker::from(Arc::new(ReentrantDropWake {
    gate: single_gate.clone(),
    wakes: Arc::clone(&wakes),
    drops: Arc::clone(&drops),
  }));
  let mut reentrant_cx = Context::from_waker(&reentrant_waker);
  {
    let mut fut = pin!(snaps.load_snapshot("p-cancel-single", SnapshotSelection::latest()));
    assert!(matches!(fut.as_mut().poll(&mut reentrant_cx), Poll::Pending));
    assert!(single_gate.is_parked());
  }
  drop(reentrant_waker);
  assert!(!single_gate.is_parked());
  assert_eq!(drops.load(Ordering::Acquire), 1);
  single_gate.release();
  assert_eq!(single_gate.wakes_sent(), 0);
  assert_eq!(wakes.load(Ordering::Acquire), 0);

  let shared_gate = WakeGate::new();
  snaps.arm_gate(shared_gate.clone());
  snaps.arm_gate(shared_gate.clone());
  let (wakes_cancelled, waker_cancelled) = waker_pair();
  let (wakes_live, waker_live) = waker_pair();
  let mut cx_cancelled = Context::from_waker(&waker_cancelled);
  let mut cx_live = Context::from_waker(&waker_live);

  let mut live_fut = pin!(snaps.load_snapshot("p-cancel-shared", SnapshotSelection::latest()));
  {
    let mut cancelled_fut = pin!(snaps.load_snapshot("p-cancel-shared", SnapshotSelection::latest()));
    assert!(matches!(cancelled_fut.as_mut().poll(&mut cx_cancelled), Poll::Pending));
    assert!(matches!(live_fut.as_mut().poll(&mut cx_live), Poll::Pending));
    assert!(shared_gate.is_parked());
  }

  assert!(shared_gate.is_parked());
  shared_gate.release();
  assert_eq!(shared_gate.wakes_sent(), 1);
  assert_eq!(wakes_cancelled.0.load(Ordering::Acquire), 0);
  assert_eq!(wakes_live.0.load(Ordering::Acquire), 1);
  assert_eq!(live_fut.as_mut().poll(&mut cx_live), Poll::Ready(Ok(None)));
}

#[test]
fn dilated_saturates_positive_overflow_and_preserves_zero() {
  if env::var("FRAKTOR_TEST_DILATED_OVERFLOW_CHILD").is_ok() {
    assert_eq!(test_time_factor(), 1e308);
    assert_eq!(dilated(Duration::ZERO), Duration::ZERO);
    assert_eq!(dilated(Duration::from_secs(5)), Duration::MAX);
    assert_eq!(dilated(Duration::MAX), Duration::MAX);
    return;
  }

  let exe = env::current_exe().expect("test binary path");
  let output = Command::new(exe)
    .args(["--exact", "dilated_saturates_positive_overflow_and_preserves_zero", "--nocapture"])
    .env("FRAKTOR_TEST_DILATED_OVERFLOW_CHILD", "1")
    .env("FRAKTOR_TEST_TIME_FACTOR", "1e308")
    .output()
    .expect("spawn overflow check child");
  assert!(
    output.status.success(),
    "overflow child failed: stdout={} stderr={}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
}

#[test]
fn journal_tck_accepts_more_than_1024_pending_polls_within_deadline() {
  JournalTck::run(|| InMemoryJournal::new().with_pending_polls(1025));
}

#[test]
fn journal_tck_rejects_replay_corruption_of_payload_metadata_timestamps_and_tags() {
  let corruptions: [(&str, RecordCorruptor); 6] = [
    ("payload", |r| r.payload.clear()),
    ("serializer_id", |r| r.serializer_id = 999),
    ("manifest", |r| r.manifest.clear()),
    ("adapter_manifest", |r| r.adapter_manifest.clear()),
    ("timestamp_millis", |r| r.timestamp_millis = 0),
    ("tags", |r| r.tags.clear()),
  ];

  for (field, corrupt) in corruptions {
    let result = catch_unwind(AssertUnwindSafe(|| {
      JournalTck::run_mode(TckMode::DirectSync, || CorruptingJournal { inner: InMemoryJournal::new(), corrupt });
    }));
    assert!(result.is_err(), "JournalTck::run_mode unexpectedly accepted corrupted `{field}`");
  }
}
