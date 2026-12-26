// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shared in-memory snapshot storage, actor-system extension, and [`SnapshotStorePort`]
//! backing [`SnapshotTestKit`](super::SnapshotTestKit)
//! (`SnapshotStorageEmulatorExtension.scala`, `PersistenceTestKitSnapshotPlugin`).

use std::{
  collections::{BTreeMap, VecDeque},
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
  serialization::{Serialization, SerializerId},
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::snapshot::protocol::{SelectedSnapshot, SnapshotMetadata};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

use super::{policy_stack::PolicySlot, ProcessingPolicy, ProcessingResult, SnapshotOperation};

#[derive(Default)]
struct SnapshotMap {
  entries: BTreeMap<String, Vec<SnapshotRecord>>,
  /// Every saved snapshot that no expectation has taken yet, in the order of the saves. Neither a
  /// deletion nor a clear changes it (`expectNextQueue`, `TestKitStorage.scala:46-90,101-137`).
  expected: BTreeMap<String, VecDeque<SnapshotRecord>>,
}

/// The snapshot that an expectation waits for.
#[derive(Clone, Copy)]
enum Awaited {
  FirstExpected,
  Stored(usize),
}

impl SnapshotMap {
  fn find(&self, persistence_id: &str, awaited: Awaited) -> Option<&SnapshotRecord> {
    match awaited {
      | Awaited::FirstExpected => self.expected.get(persistence_id)?.front(),
      | Awaited::Stored(index) => self.entries.get(persistence_id)?.get(index),
    }
  }
}

/// Shared snapshot storage for one `SnapshotTestKitPlugin` config path.
pub(super) struct SnapshotStorage {
  state: Mutex<SnapshotMap>,
  changed: Condvar,
  policy: PolicySlot<SnapshotOperation>,
}

impl Default for SnapshotStorage {
  fn default() -> Self {
    Self::new()
  }
}

impl SnapshotStorage {
  pub(super) fn new() -> Self {
    Self { state: Mutex::new(SnapshotMap::default()), changed: Condvar::new(), policy: PolicySlot::new() }
  }

  pub(super) fn policy(&self) -> &PolicySlot<SnapshotOperation> {
    &self.policy
  }

  pub(super) fn set_policy(&self, policy: Arc<dyn ProcessingPolicy<SnapshotOperation>>) {
    self.policy.set_custom(policy);
  }

  pub(super) fn reset_policy(&self) {
    self.policy.reset();
  }

  pub(super) fn add_record(&self, snapshot: SnapshotRecord) {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.expected.entry(snapshot.persistence_id.clone()).or_default().push_back(snapshot.clone());
      let rows = state.entries.entry(snapshot.persistence_id.clone()).or_default();
      rows.push(snapshot);
      rows.sort_by_key(|row| row.sequence_nr);
    }
    self.changed.notify_all();
  }

  pub(super) fn load_latest(&self, persistence_id: &str, criteria: SnapshotSelection) -> Option<SnapshotRecord> {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state
      .entries
      .get(persistence_id)
      .into_iter()
      .flat_map(|rows| rows.iter())
      .filter(|row| criteria.matches(row.sequence_nr, row.timestamp_millis))
      .max_by_key(|row| (row.sequence_nr, row.timestamp_millis))
      .cloned()
  }

  pub(super) fn read_all(&self, persistence_id: &str) -> Vec<SnapshotRecord> {
    let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    state.entries.get(persistence_id).cloned().unwrap_or_default()
  }

  pub(super) fn delete_one(&self, persistence_id: &str, sequence_nr: u64, timestamp_millis: Option<u64>) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(rows) = state.entries.get_mut(persistence_id) {
      rows.retain(|row| row.sequence_nr != sequence_nr || timestamp_millis.is_some_and(|t| row.timestamp_millis != t));
    }
  }

  pub(super) fn delete_many(&self, persistence_id: &str, criteria: SnapshotSelection) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(rows) = state.entries.get_mut(persistence_id) {
      rows.retain(|row| !criteria.matches(row.sequence_nr, row.timestamp_millis));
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

  /// Takes the next expected snapshot out of the queue (`TestKitStorage.scala:57-61`).
  pub(super) fn remove_first_expected(&self, persistence_id: &str) {
    let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let removed = state.expected.get_mut(persistence_id).and_then(VecDeque::pop_front);
    drop(state);
    drop(removed);
  }

  /// Waits for the next expected snapshot and leaves it in the queue (`TestKitStorage.scala:63-67`).
  pub(super) fn wait_for_first_expected(
    &self,
    persistence_id: &str,
    timeout: Duration,
    poll_interval: Duration,
    drive: impl Fn(),
  ) -> Option<SnapshotRecord> {
    self.wait_for(persistence_id, Awaited::FirstExpected, timeout, poll_interval, drive)
  }

  pub(super) fn wait_for_index(
    &self,
    persistence_id: &str,
    index: usize,
    timeout: Duration,
    poll_interval: Duration,
    drive: impl Fn(),
  ) -> Option<SnapshotRecord> {
    self.wait_for(persistence_id, Awaited::Stored(index), timeout, poll_interval, drive)
  }

  fn wait_for(
    &self,
    persistence_id: &str,
    awaited: Awaited,
    timeout: Duration,
    poll_interval: Duration,
    drive: impl Fn(),
  ) -> Option<SnapshotRecord> {
    let deadline = Instant::now().checked_add(timeout);
    let step = poll_interval.max(Duration::from_millis(1));
    loop {
      drive();
      let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(record) = state.find(persistence_id, awaited) {
        return Some(record.clone());
      }
      let remaining = deadline?.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
        return None;
      }
      let wait_for = remaining.min(step);
      let (guard, _) = self.changed.wait_timeout(state, wait_for).unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(record) = guard.find(persistence_id, awaited) {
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
  ) -> Vec<SnapshotRecord> {
    if count == 0 {
      return Vec::new();
    }
    let deadline = Instant::now().checked_add(timeout);
    let step = poll_interval.max(Duration::from_millis(1));
    loop {
      drive();
      let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(rows) = state.entries.get(persistence_id) {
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
      .map_or_else(Vec::new, |rows| rows.iter().skip(from_index).take(count).cloned().collect())
  }
}

struct SnapshotStorageEmulatorExtensionId;

impl ExtensionId for SnapshotStorageEmulatorExtensionId {
  type Ext = SnapshotStorageEmulatorExtension;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<SnapshotStorageEmulatorExtension, ExtensionError> {
    Ok(SnapshotStorageEmulatorExtension::new())
  }
}

/// Actor-system extension holding per-plugin-path [`SnapshotStorage`] instances
/// (`SnapshotStorageEmulatorExtension.scala`).
pub(super) struct SnapshotStorageEmulatorExtension {
  storages: Mutex<BTreeMap<String, Arc<SnapshotStorage>>>,
}

impl Extension for SnapshotStorageEmulatorExtension {}

impl SnapshotStorageEmulatorExtension {
  fn new() -> Self {
    Self { storages: Mutex::new(BTreeMap::new()) }
  }

  pub(super) fn get(system: &WeakActorSystem) -> Result<KernelArc<Self>, ExtensionError> {
    system.register_extension_with(&SnapshotStorageEmulatorExtensionId, |_| Ok(Self::new()))
  }

  pub(super) fn storage_for(&self, config_path: &str) -> Arc<SnapshotStorage> {
    let mut storages = self.storages.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    Arc::clone(storages.entry(config_path.to_owned()).or_insert_with(|| Arc::new(SnapshotStorage::new())))
  }
}

pub(super) fn decode_snapshot_payload(record: &SnapshotRecord, serialization: &Serialization) -> Message {
  serialization
    .deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)
    .unwrap_or_else(|_| Message::new(record.payload.clone()))
}

/// [`SnapshotStorePort`] implementation used by `SnapshotTestKitPlugin` actors.
pub(super) struct TestKitSnapshotPort {
  storage: Arc<SnapshotStorage>,
  serialization: KernelArc<Serialization>,
}

impl TestKitSnapshotPort {
  pub(super) const fn new(storage: Arc<SnapshotStorage>, serialization: KernelArc<Serialization>) -> Self {
    Self { storage, serialization }
  }
}

impl SnapshotStorePort for TestKitSnapshotPort {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let loaded = self.storage.load_latest(persistence_id, criteria);
    let selected = loaded.as_ref().map(|record| SelectedSnapshot {
      metadata: SnapshotMetadata {
        persistence_id: record.persistence_id.clone(),
        sequence_nr: record.sequence_nr,
        timestamp_millis: record.timestamp_millis,
      },
      snapshot: decode_snapshot_payload(record, &self.serialization),
    });
    let op = SnapshotOperation::ReadSnapshot { criteria, snapshot: selected };
    match self.storage.policy().evaluate(persistence_id, &op) {
      | ProcessingResult::Success => ready(Ok(loaded)),
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(SnapshotError::IoFailure(err.to_string().into())))
      },
    }
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let metadata = SnapshotMetadata {
      persistence_id: snapshot.persistence_id.clone(),
      sequence_nr: snapshot.sequence_nr,
      timestamp_millis: snapshot.timestamp_millis,
    };
    let op =
      SnapshotOperation::WriteSnapshot { metadata, snapshot: decode_snapshot_payload(&snapshot, &self.serialization) };
    match self.storage.policy().evaluate(&snapshot.persistence_id, &op) {
      | ProcessingResult::Success => {
        self.storage.add_record(snapshot);
        ready(Ok(()))
      },
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(SnapshotError::IoFailure(err.to_string().into())))
      },
    }
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let metadata = SnapshotMetadata {
      persistence_id: persistence_id.to_owned(),
      sequence_nr,
      timestamp_millis: timestamp_millis.unwrap_or(0),
    };
    match self.storage.policy().evaluate(persistence_id, &SnapshotOperation::DeleteSnapshotByMeta(metadata)) {
      | ProcessingResult::Success => {
        self.storage.delete_one(persistence_id, sequence_nr, timestamp_millis);
        ready(Ok(()))
      },
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(SnapshotError::IoFailure(err.to_string().into())))
      },
    }
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    match self.storage.policy().evaluate(persistence_id, &SnapshotOperation::DeleteSnapshotsByCriteria(criteria)) {
      | ProcessingResult::Success => {
        self.storage.delete_many(persistence_id, criteria);
        ready(Ok(()))
      },
      | ProcessingResult::Reject(err) | ProcessingResult::StorageFailure(err) => {
        ready(Err(SnapshotError::IoFailure(err.to_string().into())))
      },
    }
  }
}
