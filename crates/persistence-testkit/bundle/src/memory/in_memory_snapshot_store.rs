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

//! Deterministic in-memory [`SnapshotStorePort`] with fault injection and pending-future hooks.

use std::{
  collections::BTreeMap,
  sync::{Mutex, MutexGuard},
};

use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

use crate::{
  fault::{SnapshotFault, WakeGate},
  memory::{pending_port_future::StoreControl, PendingPortFuture},
};

#[derive(Default)]
struct SnapshotState {
  records: BTreeMap<String, Vec<SnapshotRecord>>,
  control: StoreControl<SnapshotFault>,
}

/// Deterministic in-memory [`SnapshotStorePort`] supporting inclusive selection criteria,
/// single and range deletion, pending polls, wake gates, and one-shot faults.
#[derive(Default)]
pub struct InMemorySnapshotStore {
  state: Mutex<SnapshotState>,
}

impl InMemorySnapshotStore {
  /// Creates an empty in-memory snapshot store with immediate future completion.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Configures the number of auto-waking pending polls before each operation completes.
  #[must_use]
  pub fn with_pending_polls(self, polls: usize) -> Self {
    self.set_pending_polls(polls);
    self
  }

  /// Updates the number of auto-waking pending polls before each operation completes.
  pub fn set_pending_polls(&self, polls: usize) {
    self.lock_state().control.set_pending_polls(polls);
  }

  /// Arms a manual [`WakeGate`] for the next constructed snapshot future.
  pub fn arm_gate(&self, gate: WakeGate) {
    self.lock_state().control.arm_gate(gate);
  }

  /// Enqueues a one-shot [`SnapshotFault`] applied on the next matching operation poll.
  pub fn inject_fault(&self, fault: SnapshotFault) {
    self.lock_state().control.inject_fault(fault);
  }

  /// Returns the number of snapshots currently stored for `persistence_id`.
  #[must_use]
  pub fn snapshot_count(&self, persistence_id: &str) -> usize {
    self.lock_state().records.get(persistence_id).map_or(0, Vec::len)
  }

  fn lock_state(&self) -> MutexGuard<'_, SnapshotState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn exec_load(&self, pid: &str, criteria: SnapshotSelection) -> Result<Option<SnapshotRecord>, SnapshotError> {
    let mut state = self.lock_state();
    if let Some(SnapshotFault::LoadFail(err)) =
      state.control.pop_fault(|f| matches!(f, SnapshotFault::LoadFail(_))).into_inner()
    {
      return Err(err);
    }
    let found = state
      .records
      .get(pid)
      .into_iter()
      .flat_map(|rows| rows.iter())
      .filter(|r| criteria.matches(r.sequence_nr, r.timestamp_millis))
      .max_by_key(|r| (r.sequence_nr, r.timestamp_millis))
      .cloned();
    Ok(found)
  }

  fn exec_save(&self, snapshot: SnapshotRecord) -> Result<(), SnapshotError> {
    let mut state = self.lock_state();
    if let Some(SnapshotFault::SaveFail(err)) =
      state.control.pop_fault(|f| matches!(f, SnapshotFault::SaveFail(_))).into_inner()
    {
      return Err(err);
    }
    let rows = state.records.entry(snapshot.persistence_id.clone()).or_default();
    rows.retain(|r| r.sequence_nr != snapshot.sequence_nr || r.timestamp_millis != snapshot.timestamp_millis);
    rows.push(snapshot);
    Ok(())
  }

  fn exec_delete(&self, pid: &str, seq: u64, ts: Option<u64>) -> Result<(), SnapshotError> {
    let mut state = self.lock_state();
    if let Some(SnapshotFault::DeleteFail(err)) =
      state.control.pop_fault(|f| matches!(f, SnapshotFault::DeleteFail(_))).into_inner()
    {
      return Err(err);
    }
    if let Some(rows) = state.records.get_mut(pid) {
      rows.retain(|r| r.sequence_nr != seq || ts.is_some_and(|t| r.timestamp_millis != t));
    }
    Ok(())
  }

  fn exec_delete_many(&self, pid: &str, criteria: SnapshotSelection) -> Result<(), SnapshotError> {
    let mut state = self.lock_state();
    if let Some(SnapshotFault::DeleteManyFail(err)) =
      state.control.pop_fault(|f| matches!(f, SnapshotFault::DeleteManyFail(_))).into_inner()
    {
      return Err(err);
    }
    if let Some(rows) = state.records.get_mut(pid) {
      rows.retain(|r| !criteria.matches(r.sequence_nr, r.timestamp_millis));
    }
    Ok(())
  }
}

impl SnapshotStorePort for InMemorySnapshotStore {
  type LoadFuture<'a> = PendingPortFuture<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = PendingPortFuture<'a, Result<(), SnapshotError>>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = PendingPortFuture<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_load(persistence_id, criteria))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_save(snapshot))
  }

  fn delete_snapshot<'a>(&'a self, pid: &'a str, seq: u64, ts: Option<u64>) -> Self::DeleteFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_delete(pid, seq, ts))
  }

  fn delete_snapshots<'a>(&'a self, pid: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_delete_many(pid, criteria))
  }
}
