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

//! Plugins that hold back the answer of the calls chosen by the test and answer all others at once.

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};

/// A call that a plugin can leave without an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Call {
  LoadSnapshot,
  SaveSnapshot,
  ReadHighest,
  Replay,
  Write,
  GetState,
  UpsertState,
  DeleteEvents,
  DeleteSnapshot,
  DeleteSnapshots,
  DeleteState,
}

#[derive(Default)]
struct Gate {
  started: bool,
  open: bool,
  waker: Option<Waker>,
  replay_callback: Option<RecoveryCallback>,
}

type SharedGate = Arc<Mutex<Gate>>;

/// Completes with `value` once its gate, if any, is open.
pub(crate) struct Answer<T> {
  value: Option<T>,
  gate: Option<SharedGate>,
}

impl<T> Unpin for Answer<T> {}

impl<T> Future for Answer<T> {
  type Output = T;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    if let Some(gate) = &self.gate {
      let mut gate = gate.lock().expect("gate");
      gate.started = true;
      if !gate.open {
        gate.waker = Some(cx.waker().clone());
        return Poll::Pending;
      }
    }
    Poll::Ready(self.value.take().expect("polled once after completion"))
  }
}

/// A journal, snapshot store and durable state store with one stored event per persistence ID.
#[derive(Clone, Default)]
pub(crate) struct SilentStore {
  gates: Arc<Mutex<BTreeMap<(Call, String), SharedGate>>>,
}

impl SilentStore {
  /// Leaves `call` for `persistence_id` without an answer until [`Self::release`].
  pub(crate) fn silence(&self, call: Call, persistence_id: &str) {
    self.gates.lock().expect("gates").insert((call, persistence_id.into()), SharedGate::default());
  }

  /// Answers a call that was silenced.
  pub(crate) fn release(&self, call: Call, persistence_id: &str) {
    let gate = self.gate(call, persistence_id).expect("a silenced call");
    let waker = {
      let mut gate = gate.lock().expect("gate");
      gate.open = true;
      gate.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Tells if a silenced call has reached this store.
  pub(crate) fn started(&self, call: Call, persistence_id: &str) -> bool {
    self.gate(call, persistence_id).is_some_and(|gate| gate.lock().expect("gate").started)
  }

  /// Delivers one replayed event to an in-flight silenced replay without completing it.
  pub(crate) fn emit_replay_event(&self, persistence_id: &str) {
    let gate = self.gate(Call::Replay, persistence_id).expect("a silenced replay");
    let mut gate = gate.lock().expect("gate");
    if let Some(callback) = gate.replay_callback.as_mut() {
      let _result = callback(event(persistence_id));
    }
  }

  fn gate(&self, call: Call, persistence_id: &str) -> Option<SharedGate> {
    self.gates.lock().expect("gates").get(&(call, persistence_id.into())).cloned()
  }

  fn answer<T>(&self, call: Call, persistence_id: &str, value: T) -> Answer<T> {
    Answer { value: Some(value), gate: self.gate(call, persistence_id) }
  }
}

impl JournalPort for SilentStore {
  type DeleteFuture<'a> = Answer<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Answer<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Answer<Result<(), JournalError>>;
  type WriteFuture<'a> = Answer<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let stored = Ok(vec![Ok(()); batches.len()]);
    self.answer(Call::Write, batches[0].persistence_id(), stored)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    _: u64,
    _: u64,
    _: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    if let Some(gate) = self.gate(Call::Replay, persistence_id) {
      gate.lock().expect("gate").replay_callback = Some(recovery_callback);
      return Answer { value: Some(Ok(())), gate: Some(gate) };
    }
    self.answer(Call::Replay, persistence_id, recovery_callback(event(persistence_id)))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    self.answer(Call::DeleteEvents, persistence_id, Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    self.answer(Call::ReadHighest, persistence_id, Ok(1))
  }
}

impl SnapshotStorePort for SilentStore {
  type DeleteFuture<'a> = Answer<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Answer<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Answer<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Answer<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    self.answer(Call::LoadSnapshot, persistence_id, Ok(None))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.answer(Call::SaveSnapshot, &snapshot.persistence_id, Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, persistence_id: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    self.answer(Call::DeleteSnapshot, persistence_id, Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, persistence_id: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    self.answer(Call::DeleteSnapshots, persistence_id, Ok(()))
  }
}

impl DurableStateStorePort for SilentStore {
  type DeleteFuture<'a> = Answer<Result<(), DurableStateError>>;
  type GetFuture<'a> = Answer<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Answer<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    self.answer(Call::GetState, persistence_id, Ok((None, 0)))
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    self.answer(Call::UpsertState, &record.persistence_id, Ok(()))
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    self.answer(Call::DeleteState, persistence_id, Ok(()))
  }
}

pub(crate) fn plugin_id() -> PersistencePluginId {
  PersistencePluginId::new("silent.store").expect("plugin id")
}

pub(crate) fn event(persistence_id: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: persistence_id.into(),
    sequence_nr: 1,
    payload: vec![1],
    serializer_id: 1,
    manifest: "limit".into(),
    adapter_manifest: String::new(),
    writer_uuid: "writer".into(),
    timestamp_millis: 1,
    tags: Vec::new(),
    deleted: false,
  }
}

pub(crate) fn snapshot(persistence_id: &str) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: persistence_id.into(),
    sequence_nr: 1,
    timestamp_millis: 1,
    payload: vec![1],
    serializer_id: 1,
    manifest: "limit".into(),
  }
}
