// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shared in-memory event storage, actor-system extension, and [`JournalPort`] backing
//! [`PersistenceTestKit`](super::PersistenceTestKit)
//! (`EventStorage.scala`, `InMemStorageExtension.scala`, `PersistenceTestKitPlugin.scala`).

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  sync::{Arc, Condvar, Mutex},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    extension::{Extension, ExtensionError, ExtensionId},
  },
  message::Message,
  serialization::Serialization,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::adapter::PersistentRepr;
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};

use super::{policy_stack::PolicySlot, JournalOperation, ProcessingPolicy, ProcessingResult};

#[derive(Default)]
struct StorageMap {
  entries: BTreeMap<String, (u64, Vec<JournalRecord>)>,
}

/// Shared event storage for one `PersistenceTestKitPlugin` config path.
pub(super) struct EventStorage {
  state: Mutex<StorageMap>,
  changed: Condvar,
  policy: PolicySlot<JournalOperation>,
}

impl Default for EventStorage {
  fn default() -> Self {
    Self::new()
  }
}

impl EventStorage {
  pub(super) fn new() -> Self {
    Self { state: Mutex::new(StorageMap::default()), changed: Condvar::new(), policy: PolicySlot::new() }
  }

  pub(super) fn policy(&self) -> &PolicySlot<JournalOperation> {
    &self.policy
  }

  pub(super) fn set_policy(&self, policy: Arc<dyn ProcessingPolicy<JournalOperation>>) {
    self.policy.set_custom(policy);
  }

  pub(super) fn reset_policy(&self) {
    self.policy.reset();
  }

  pub(super) fn add_records(&self, persistence_id: &str, records: Vec<JournalRecord>) {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      let (highest, rows) = state.entries.entry(persistence_id.to_owned()).or_insert_with(|| (0, Vec::new()));
      for record in records {
        *highest = (*highest).max(record.sequence_nr);
        rows.push(record);
      }
      rows.sort_by_key(|r| r.sequence_nr);
    }
    self.changed.notify_all();
  }

  pub(super) fn next_sequence_nr(&self, persistence_id: &str) -> u64 {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.get(persistence_id).map_or(1, |(highest, _)| highest.saturating_add(1))
  }

  pub(super) fn highest_sequence_nr(&self, persistence_id: &str) -> u64 {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.get(persistence_id).map_or(0, |(highest, _)| *highest)
  }

  pub(super) fn read_all(&self, persistence_id: &str) -> Vec<JournalRecord> {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.get(persistence_id).map_or_else(Vec::new, |(_, rows)| rows.clone())
  }

  pub(super) fn read_range(&self, persistence_id: &str, from: u64, to: u64, max: u64) -> Vec<JournalRecord> {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let limit = usize::try_from(max).unwrap_or(usize::MAX);
    state
      .entries
      .get(persistence_id)
      .into_iter()
      .flat_map(|(_, rows)| rows.iter())
      .filter(|row| !row.deleted && row.sequence_nr >= from && row.sequence_nr <= to)
      .take(limit)
      .cloned()
      .collect()
  }

  pub(super) fn delete_to(&self, persistence_id: &str, to_sequence_nr: u64) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((_, rows)) = state.entries.get_mut(persistence_id) {
      rows.retain(|row| row.sequence_nr > to_sequence_nr);
    }
  }

  pub(super) fn clear_all(&self) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.clear();
  }

  pub(super) fn remove_key(&self, persistence_id: &str) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.remove(persistence_id);
  }

  pub(super) fn clear_all_preserving_seq_numbers(&self) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    for (_, rows) in state.entries.values_mut() {
      rows.clear();
    }
  }

  pub(super) fn clear_key_preserving_seq_number(&self, persistence_id: &str) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((_, rows)) = state.entries.get_mut(persistence_id) {
      rows.clear();
    }
  }

  pub(super) fn wait_for_index(
    &self,
    persistence_id: &str,
    index: usize,
    timeout: Duration,
    poll_interval: Duration,
    drive: impl Fn(),
  ) -> Option<JournalRecord> {
    let deadline = Instant::now().checked_add(timeout);
    let step = poll_interval.max(Duration::from_millis(1));
    loop {
      drive();
      let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(record) = state.entries.get(persistence_id).and_then(|(_, rows)| rows.get(index)) {
        return Some(record.clone());
      }
      let remaining = match deadline {
        | Some(limit) => limit.saturating_duration_since(Instant::now()),
        | None => return None,
      };
      if remaining.is_zero() {
        return None;
      }
      let wait_for = remaining.min(step);
      let (guard, _) = self.changed.wait_timeout(state, wait_for).unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(record) = guard.entries.get(persistence_id).and_then(|(_, rows)| rows.get(index)) {
        return Some(record.clone());
      }
      drop(guard);
    }
  }

  pub(super) fn wait_for_many(
    &self,
    persistence_id: &str,
    from_index: usize,
    count: usize,
    timeout: Duration,
    poll_interval: Duration,
    drive: impl Fn(),
  ) -> Vec<JournalRecord> {
    if count == 0 {
      return Vec::new();
    }
    let deadline = Instant::now().checked_add(timeout);
    let step = poll_interval.max(Duration::from_millis(1));
    loop {
      drive();
      let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some((_, rows)) = state.entries.get(persistence_id) {
        if rows.len() >= from_index.saturating_add(count) {
          return rows[from_index..from_index + count].to_vec();
        }
      }
      let remaining = match deadline {
        | Some(limit) => limit.saturating_duration_since(Instant::now()),
        | None => break,
      };
      if remaining.is_zero() {
        break;
      }
      let wait_for = remaining.min(step);
      let (guard, _) = self.changed.wait_timeout(state, wait_for).unwrap_or_else(|poisoned| poisoned.into_inner());
      drop(guard);
    }
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state
      .entries
      .get(persistence_id)
      .map_or_else(Vec::new, |(_, rows)| rows.iter().skip(from_index).take(count).cloned().collect())
  }
}

struct InMemStorageExtensionId;

impl ExtensionId for InMemStorageExtensionId {
  type Ext = InMemStorageExtension;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<InMemStorageExtension, ExtensionError> {
    Ok(InMemStorageExtension::new())
  }
}

/// Actor-system extension holding per-plugin-path [`EventStorage`] instances
/// (`InMemStorageExtension.scala`).
pub(super) struct InMemStorageExtension {
  storages: Mutex<BTreeMap<String, Arc<EventStorage>>>,
}

impl Extension for InMemStorageExtension {}

impl InMemStorageExtension {
  fn new() -> Self {
    Self { storages: Mutex::new(BTreeMap::new()) }
  }

  pub(super) fn get(system: &WeakActorSystem) -> Result<KernelArc<Self>, ExtensionError> {
    system.register_extension_with(&InMemStorageExtensionId, |_| Ok(Self::new()))
  }

  pub(super) fn storage_for(&self, config_path: &str) -> Arc<EventStorage> {
    let mut storages = self.storages.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    Arc::clone(storages.entry(config_path.to_owned()).or_insert_with(|| Arc::new(EventStorage::new())))
  }
}

/// [`JournalPort`] implementation used by `PersistenceTestKitPlugin` actors.
pub(super) struct TestKitJournalPort {
  storage: Arc<EventStorage>,
  serialization: KernelArc<Serialization>,
}

impl TestKitJournalPort {
  pub(super) const fn new(storage: Arc<EventStorage>, serialization: KernelArc<Serialization>) -> Self {
    Self { storage, serialization }
  }

  fn decode_messages(&self, records: &[JournalRecord]) -> Vec<Message> {
    records
      .iter()
      .map(|record| {
        PersistentRepr::from_journal_record(record, &self.serialization)
          .map_or_else(|_| Message::new(record.payload.clone()), |repr| repr.payload)
      })
      .collect()
  }
}

impl JournalPort for TestKitJournalPort {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut decisions = Vec::with_capacity(batches.len());
    for batch in batches {
      let pid = batch.persistence_id().to_owned();
      let records = batch.into_records();
      let messages = self.decode_messages(&records);
      match self.storage.policy().evaluate(&pid, &JournalOperation::WriteEvents(messages)) {
        | ProcessingResult::Success => {
          self.storage.add_records(&pid, records);
          decisions.push(Ok(()));
        },
        | ProcessingResult::Reject(err) => {
          decisions.push(Err(JournalError::Rejected(err.to_string().into())));
        },
        | ProcessingResult::StorageFailure(err) => {
          return ready(Err(JournalError::IoFailure(err.to_string().into())));
        },
      }
    }
    ready(Ok(decisions))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let records = self.storage.read_range(persistence_id, from_sequence_nr, to_sequence_nr, max);
    let messages = self.decode_messages(&records);
    match self.storage.policy().evaluate(persistence_id, &JournalOperation::ReadEvents(messages)) {
      | ProcessingResult::Success => ready(records.into_iter().try_for_each(&mut recovery_callback)),
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(JournalError::IoFailure(err.to_string().into())))
      },
    }
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    match self.storage.policy().evaluate(persistence_id, &JournalOperation::DeleteEvents(to_sequence_nr)) {
      | ProcessingResult::Success => {
        self.storage.delete_to(persistence_id, to_sequence_nr);
        ready(Ok(()))
      },
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(JournalError::IoFailure(err.to_string().into())))
      },
    }
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    match self.storage.policy().evaluate(persistence_id, &JournalOperation::ReadSeqNum) {
      | ProcessingResult::Success => ready(Ok(self.storage.highest_sequence_nr(persistence_id).max(from_sequence_nr))),
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(JournalError::IoFailure(err.to_string().into())))
      },
    }
  }
}
