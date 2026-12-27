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

//! Deterministic in-memory [`DurableStateStorePort`] with CAS revisions, tombstones, and faults.

use std::{
  collections::BTreeMap,
  sync::{Mutex, MutexGuard},
};

use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};

use crate::{
  fault::{DurableStateFault, WakeGate},
  memory::{pending_port_future::StoreControl, PendingPortFuture},
};

#[derive(Default)]
struct StoredEntry {
  record: Option<DurableStateRecord>,
  revision: u64,
}

#[derive(Default)]
struct DurableStateStorage {
  entries: BTreeMap<String, StoredEntry>,
  control: StoreControl<DurableStateFault>,
}

/// Deterministic in-memory [`DurableStateStorePort`] enforcing optimistic CAS revisions,
/// preserving deletion tombstones and tags, and supporting fault injection and wake gates.
#[derive(Default)]
pub struct InMemoryDurableStateStore {
  state: Mutex<DurableStateStorage>,
}

impl InMemoryDurableStateStore {
  /// Creates an empty in-memory durable state store with immediate future completion.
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

  /// Arms a manual [`WakeGate`] for the next constructed durable state future.
  pub fn arm_gate(&self, gate: WakeGate) {
    self.lock_state().control.arm_gate(gate);
  }

  /// Enqueues a one-shot [`DurableStateFault`] applied on the next matching operation poll.
  pub fn inject_fault(&self, fault: DurableStateFault) {
    self.lock_state().control.inject_fault(fault);
  }

  /// Returns the current stored revision (`0` if never written) for `persistence_id`.
  #[must_use]
  pub fn stored_revision(&self, persistence_id: &str) -> u64 {
    self.lock_state().entries.get(persistence_id).map_or(0, |slot| slot.revision)
  }

  /// `PersistenceTestKitDurableStateStore.clearAll`
  /// (`PersistenceTestKitDurableStateStore.scala:56-58`).
  pub(crate) fn clear_all(&self) {
    self.lock_state().entries.clear();
  }

  /// Forgets the state and the revision (`PersistenceTestKitDurableStateStore.scala:60-62`).
  pub(crate) fn clear_by_persistence_id(&self, persistence_id: &str) {
    self.lock_state().entries.remove(persistence_id);
  }

  fn lock_state(&self) -> MutexGuard<'_, DurableStateStorage> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn exec_get(&self, pid: &str) -> Result<(Option<DurableStateRecord>, u64), DurableStateError> {
    let mut state = self.lock_state();
    if let Some(DurableStateFault::GetFail(err)) =
      state.control.pop_fault(|f| matches!(f, DurableStateFault::GetFail(_)))
    {
      return Err(err);
    }
    Ok(state.entries.get(pid).map_or((None, 0), |slot| (slot.record.clone(), slot.revision)))
  }

  fn exec_upsert(&self, record: DurableStateRecord) -> Result<(), DurableStateError> {
    let mut state = self.lock_state();
    if let Some(DurableStateFault::UpsertFail(err)) =
      state.control.pop_fault(|f| matches!(f, DurableStateFault::UpsertFail(_)))
    {
      return Err(err);
    }
    let slot = state.entries.entry(record.persistence_id.clone()).or_default();
    let Some(expected) = slot.revision.checked_add(1) else {
      return Err(DurableStateError::Rejected("durable state revision exhausted".into()));
    };
    if record.revision != expected {
      return Err(DurableStateError::RevisionConflict { expected, actual: record.revision });
    }
    slot.revision = expected;
    slot.record = Some(record);
    Ok(())
  }

  fn exec_delete(&self, pid: &str, expected_revision: Option<u64>) -> Result<(), DurableStateError> {
    let mut state = self.lock_state();
    if let Some(DurableStateFault::DeleteFail(err)) =
      state.control.pop_fault(|f| matches!(f, DurableStateFault::DeleteFail(_)))
    {
      return Err(err);
    }
    let slot = state.entries.entry(pid.to_owned()).or_default();
    let Some(expected) = slot.revision.checked_add(1) else {
      return Err(DurableStateError::Rejected("durable state revision exhausted".into()));
    };
    if let Some(actual) = expected_revision.filter(|rev| *rev != expected) {
      return Err(DurableStateError::RevisionConflict { expected, actual });
    }
    slot.revision = expected;
    slot.record = None;
    Ok(())
  }
}

impl DurableStateStorePort for InMemoryDurableStateStore {
  type GetFuture<'a> = PendingPortFuture<'a, Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = PendingPortFuture<'a, Result<(), DurableStateError>>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_get(persistence_id))
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_upsert(record))
  }

  fn delete_object<'a>(&'a self, pid: &'a str, expected_rev: Option<u64>) -> Self::DeleteFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_delete(pid, expected_rev))
  }
}
