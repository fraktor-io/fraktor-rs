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

//! Actor-backed `SnapshotTestKit` matching Apache Pekko v2.0.0
//! `persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/
//! PersistenceTestKit.scala:320-430`.

use std::{any::type_name, collections::BTreeMap, fmt::Debug, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::{ActorSystem, WeakActorSystem},
  drop_one_by_one::DropOneByOne,
  message::Message,
  serialization::{Serialization, SerializationExtension, SerializerId, Serializers},
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_persistence_kernel::extension::{Persistence, PersistenceSetup};
use fraktor_persistence_port::snapshot::SnapshotRecord;

use super::{
  expectation_wait::ExpectationWait,
  store_emulator::{SnapshotStorage, SnapshotStorageEmulatorExtension},
  PersistenceTestKitSettings, ProcessingPolicy, ProcessingResult, SnapshotMeta, SnapshotOperation,
  SnapshotTestKitPlugin, TestKitError,
};
use crate::dilated;

/// Actor-backed testkit for inspecting saved snapshots, preloading snapshots for recovery, and
/// injecting snapshot store failures against a live [`ActorSystem`]
/// (`SnapshotTestKit`, `PersistenceTestKit.scala:320-430`).
pub struct SnapshotTestKit {
  system: WeakActorSystem,
  storage: Arc<SnapshotStorage>,
  serialization: KernelArc<Serialization>,
  settings: PersistenceTestKitSettings,
  indices: BTreeMap<String, usize>,
}

impl SnapshotTestKit {
  /// Creates a [`SnapshotTestKit`] attached to the default testkit snapshot store
  /// ([`SnapshotTestKitPlugin::PLUGIN_ID`]) with default [`PersistenceTestKitSettings`].
  ///
  /// # Errors
  ///
  /// Returns [`TestKitError::PluginNotConfigured`] when the testkit snapshot store plugin is not
  /// registered on `system`.
  pub fn new(system: &ActorSystem) -> Result<Self, TestKitError> {
    Self::with_plugin_id(system, SnapshotTestKitPlugin::PLUGIN_ID, PersistenceTestKitSettings::new())
  }

  /// Creates a [`SnapshotTestKit`] attached to [`SnapshotTestKitPlugin::PLUGIN_ID`] with custom
  /// [`PersistenceTestKitSettings`].
  ///
  /// # Errors
  ///
  /// Returns [`TestKitError::PluginNotConfigured`] when the testkit snapshot store plugin is not
  /// registered on `system`.
  pub fn with_settings(system: &ActorSystem, settings: PersistenceTestKitSettings) -> Result<Self, TestKitError> {
    Self::with_plugin_id(system, SnapshotTestKitPlugin::PLUGIN_ID, settings)
  }

  /// Creates a [`SnapshotTestKit`] attached to a custom snapshot store `plugin_id` registered on
  /// `system`.
  ///
  /// An empty `plugin_id` stands for the default snapshot store of `system`.
  ///
  /// # Errors
  ///
  /// Returns [`TestKitError::PluginNotConfigured`] when `plugin_id` cannot be resolved by
  /// [`Persistence`], or [`TestKitError::Extension`] when system extensions fail to load.
  pub fn with_plugin_id(
    system: &ActorSystem,
    plugin_id: &str,
    settings: PersistenceTestKitSettings,
  ) -> Result<Self, TestKitError> {
    let weak = system.downgrade();
    let persistence = Persistence::get(&weak).map_err(|err| TestKitError::Extension(err.to_string()))?;
    persistence
      .snapshot_store_for(plugin_id)
      .map_err(|err| TestKitError::PluginNotConfigured { plugin_id: plugin_id.to_owned(), reason: err.to_string() })?;
    let serialization =
      system.extension(&SerializationExtension).map_err(|err| TestKitError::Extension(err.to_string()))?;
    let ext = SnapshotStorageEmulatorExtension::get(&weak).map_err(|err| TestKitError::Extension(err.to_string()))?;
    // The plugin actor stores under the resolved path, so an empty id has to name the default here, too.
    let storage = if plugin_id.is_empty() {
      let default =
        weak.read_setup(|setup| setup.get::<PersistenceSetup>().map(|setup| setup.default_snapshot_store().to_owned()));
      ext.storage_for(&default.flatten().unwrap_or_default())
    } else {
      ext.storage_for(plugin_id)
    };
    Ok(Self { system: weak, storage, serialization, settings, indices: BTreeMap::new() })
  }

  /// Preloads `(SnapshotMeta, payload)` entries into snapshot storage for `persistence_id`,
  /// advancing the expectation cursor past each entry as it is stored
  /// (`PersistenceTestKit.scala:384-389`). If an entry fails, the ones before it stay stored.
  ///
  /// # Panics
  ///
  /// Panics if any snapshot payload cannot be serialized by the actor system's [`Serialization`].
  pub fn persist_for_recovery(&mut self, persistence_id: &str, snapshots: Vec<(SnapshotMeta, Message)>) {
    for (meta, payload) in DropOneByOne(snapshots) {
      let payload = UserValue::new(payload);
      let serializer = self.serialization.find_serializer_for(&payload).expect("find snapshot serializer");
      let bytes = serializer.to_binary(&payload).expect("serialize recovery snapshot");
      let manifest = Serializers::manifest_for(serializer.as_ref(), &payload, self.serialization.types())
        .expect("name the type of the recovery snapshot")
        .into_owned();
      let record = SnapshotRecord {
        persistence_id: persistence_id.to_owned(),
        sequence_nr: meta.sequence_nr,
        timestamp_millis: meta.timestamp_millis,
        payload: bytes,
        serializer_id: serializer.identifier().value(),
        manifest,
      };
      self.storage.add_record(record);
      let next = self.next_index(persistence_id).saturating_add(1);
      self.indices.insert(persistence_id.to_owned(), next);
    }
  }

  /// Returns all snapshots currently stored for `persistence_id`
  /// (`PersistenceTestKit.scala:402-407`).
  ///
  /// # Panics
  ///
  /// Panics if any stored snapshot record cannot be deserialized.
  #[must_use]
  pub fn persisted_in_storage(&self, persistence_id: &str) -> Vec<(SnapshotMeta, Message)> {
    let mut snapshots = DropOneByOne(Vec::new());
    for record in self.storage.read_all(persistence_id) {
      let payload = self
        .serialization
        .deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)
        .expect("deserialize stored snapshot");
      snapshots.push((SnapshotMeta::new(record.sequence_nr, record.timestamp_millis), payload));
    }
    snapshots.into_inner()
  }

  /// Asserts that the next saved snapshot for `persistence_id` equals `expected` within the
  /// configured `assert_timeout`, and takes it out of the queue of saved snapshots. Deleting
  /// snapshots does not change that queue (`PersistenceTestKit.scala:343-351`).
  ///
  /// # Panics
  ///
  /// Panics if no snapshot arrives before the deadline, has a different type, or does not equal
  /// `expected`.
  pub fn expect_next_persisted<T>(&mut self, persistence_id: &str, expected: T) -> T
  where
    T: Clone + PartialEq + Debug + Send + Sync + 'static,
  {
    let snapshot = self.expect_next_persisted_with_timeout(persistence_id, expected, self.settings.assert_timeout());
    self.storage.remove_first_expected(persistence_id);
    snapshot
  }

  /// Asserts that the next saved snapshot for `persistence_id` equals `expected` within
  /// `dilated(max)`. Does not advance the cursor on mismatch.
  ///
  /// The snapshot stays in the queue, so the next
  /// [`expect_next_persisted`](Self::expect_next_persisted) sees it again
  /// (`TestOps.scala:153-164`, `PersistenceTestKit.scala:343-351`).
  ///
  /// # Panics
  ///
  /// Panics if no snapshot arrives before `dilated(max)`, has a different type, or does not equal
  /// `expected`.
  pub fn expect_next_persisted_with_timeout<T>(&mut self, persistence_id: &str, expected: T, max: Duration) -> T
  where
    T: Clone + PartialEq + Debug + Send + Sync + 'static,
  {
    let expected = UserValue::new(expected);
    let next_idx = self.next_index(persistence_id);
    let record =
      self.wait_for(max).until(|| self.storage.first_expected(persistence_id)).into_inner().unwrap_or_else(|| {
        panic!("Failed to persist snapshot {:?} for [{persistence_id}], got None instead", *expected)
      });
    let payload = self.read(&record);
    let actual = payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
      panic!(
        "Failed to persist snapshot {:?} for [{persistence_id}], expected [{}] but got [{}]",
        *expected,
        type_name::<T>(),
        payload.payload_type_name()
      )
    });
    let actual = UserValue::new(actual);
    assert_eq!(*actual, *expected, "Failed to persist snapshot {:?}, got {:?} instead", *expected, *actual);
    self.indices.insert(persistence_id.to_owned(), next_idx + 1);
    actual.into_inner()
  }

  /// Asserts that the next saved snapshot for `persistence_id` has type `T` within the configured
  /// `assert_timeout`.
  ///
  /// # Panics
  ///
  /// Panics if no snapshot arrives before the deadline or the snapshot does not downcast to `T`.
  pub fn expect_next_persisted_type<T>(&mut self, persistence_id: &str) -> T
  where
    T: Clone + Send + Sync + 'static,
  {
    self.expect_next_persisted_type_with_timeout(persistence_id, self.settings.assert_timeout())
  }

  /// Asserts that the next saved snapshot for `persistence_id` has type `T` within `dilated(max)`.
  ///
  /// # Panics
  ///
  /// Panics if no snapshot arrives before `dilated(max)` or the snapshot does not downcast to `T`.
  pub fn expect_next_persisted_type_with_timeout<T>(&mut self, persistence_id: &str, max: Duration) -> T
  where
    T: Clone + Send + Sync + 'static,
  {
    let next_idx = self.next_index(persistence_id);
    let record = self
      .wait_for(max)
      .until(|| self.storage.record_at(persistence_id, next_idx))
      .into_inner()
      .unwrap_or_else(|| panic!("Expected snapshot [{}] for [{persistence_id}] but got none", type_name::<T>()));
    let payload = self.read(&record);
    let value = payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
      panic!(
        "Expected snapshot [{}] for [{persistence_id}] but got unexpected [{}]",
        type_name::<T>(),
        payload.payload_type_name()
      )
    });
    self.indices.insert(persistence_id.to_owned(), next_idx + 1);
    value
  }

  /// Asserts that no further snapshot is saved for `persistence_id` during the configured
  /// `assert_timeout`.
  ///
  /// # Panics
  ///
  /// Panics if a snapshot is already present or arrives during the window.
  pub fn expect_nothing_persisted(&self, persistence_id: &str) {
    self.expect_nothing_persisted_with_timeout(persistence_id, self.settings.assert_timeout());
  }

  /// Asserts that no further snapshot is saved for `persistence_id` during `dilated(max)`.
  ///
  /// # Panics
  ///
  /// Panics if a snapshot is already present or arrives before `dilated(max)` elapses.
  pub fn expect_nothing_persisted_with_timeout(&self, persistence_id: &str, max: Duration) {
    let next_idx = self.next_index(persistence_id);
    if let Some(found) = self.wait_for(max).until(|| self.storage.record_at(persistence_id, next_idx)).into_inner() {
      panic!(
        "Found persisted snapshot at seqNr {} for [{persistence_id}], but expected None instead",
        found.sequence_nr
      );
    }
  }

  /// Receives the next `count` saved snapshots of type `T` for `persistence_id` within the
  /// configured `assert_timeout`.
  ///
  /// # Panics
  ///
  /// Panics if fewer than `count` snapshots arrive before the deadline or any snapshot does not
  /// match `T`.
  pub fn receive_persisted<T>(&mut self, persistence_id: &str, count: usize) -> Vec<T>
  where
    T: Clone + Send + Sync + 'static,
  {
    self.receive_persisted_with_timeout(persistence_id, count, self.settings.assert_timeout())
  }

  /// Receives the next `count` saved snapshots of type `T` for `persistence_id` within
  /// `dilated(max)`.
  ///
  /// # Panics
  ///
  /// Panics if fewer than `count` snapshots arrive before `dilated(max)` or any snapshot does not
  /// match `T`.
  pub fn receive_persisted_with_timeout<T>(&mut self, persistence_id: &str, count: usize, max: Duration) -> Vec<T>
  where
    T: Clone + Send + Sync + 'static,
  {
    let next_idx = self.next_index(persistence_id);
    let stored = || self.storage.records_from(persistence_id, next_idx, count);
    let records = self
      .wait_for(max)
      .until(|| Some(stored()).filter(|records| records.len() == count))
      .into_inner()
      .unwrap_or_else(stored);
    assert_eq!(
      records.len(),
      count,
      "Could read only {} snapshots for [{persistence_id}] instead of expected {count}",
      records.len()
    );
    let mut typed = DropOneByOne(Vec::with_capacity(count));
    for record in &records {
      let payload = self.read(record);
      let value = payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
        panic!(
          "Persisted snapshot for [{persistence_id}] has type [{}], expected [{}]",
          payload.payload_type_name(),
          type_name::<T>()
        )
      });
      typed.push(value);
    }
    self.indices.insert(persistence_id.to_owned(), next_idx + count);
    typed.into_inner()
  }

  /// Clears all stored snapshots.
  pub fn clear_all(&mut self) {
    self.storage.clear_all();
    self.indices.clear();
  }

  /// Clears stored snapshots for `persistence_id`.
  pub fn clear_by_persistence_id(&mut self, persistence_id: &str) {
    self.storage.remove_key(persistence_id);
    self.indices.remove(persistence_id);
  }

  /// Replaces the active snapshot store processing policy.
  pub fn with_policy(&self, policy: Arc<dyn ProcessingPolicy<SnapshotOperation>>) -> &Self {
    self.storage.set_policy(policy);
    self
  }

  /// Resets the snapshot store processing policy back to `PassAll`.
  pub fn reset_policy(&self) {
    self.storage.reset_policy();
  }

  /// Fails the next `n` snapshot operations that `cond` matches with `cause`
  /// (`failNextNOpsCond`, `TestOps.scala:87-91`).
  pub fn fail_next_n_ops_cond_with(
    &self,
    cond: impl Fn(&str, &SnapshotOperation) -> bool + Send + Sync + 'static,
    n: usize,
    cause: TestKitError,
  ) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), cond);
  }

  /// Fails the next `n` snapshot operations of any kind with `cause`.
  pub fn fail_next_n_ops_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, _| true);
  }

  /// Fails the next `n` snapshot operations of any kind with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_n_ops(&self, n: usize) {
    self.fail_next_n_ops_with(n, TestKitError::ExpectedFailure);
  }

  /// Fails the next snapshot write for any persistence id with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_persisted(&self) {
    self.fail_next_n_persisted_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next snapshot write for any persistence id with `cause`.
  pub fn fail_next_persisted_with(&self, cause: TestKitError) {
    self.fail_next_n_persisted_with(1, cause);
  }

  /// Fails the next `n` snapshot writes for any persistence id with `cause`.
  pub fn fail_next_n_persisted_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, SnapshotOperation::WriteSnapshot { .. })
    });
  }

  /// Fails the next `n` snapshot writes for `persistence_id` with `cause`.
  pub fn fail_next_n_persisted_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), move |pid, op| {
      pid == target && matches!(op, SnapshotOperation::WriteSnapshot { .. })
    });
  }

  /// Fails the next snapshot read for any persistence id with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_read(&self) {
    self.fail_next_n_reads_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next snapshot read for `persistence_id` with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_read_for(&self, persistence_id: &str) {
    self.fail_next_n_reads_for_with(persistence_id, 1, TestKitError::ExpectedFailure);
  }

  /// Fails the next `n` snapshot reads for any persistence id with `cause`.
  pub fn fail_next_n_reads_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, SnapshotOperation::ReadSnapshot { .. })
    });
  }

  /// Fails the next `n` snapshot reads for `persistence_id` with `cause`.
  pub fn fail_next_n_reads_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), move |pid, op| {
      pid == target && matches!(op, SnapshotOperation::ReadSnapshot { .. })
    });
  }

  /// Fails the next snapshot delete for any persistence id with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_delete(&self) {
    self.fail_next_n_deletes_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next snapshot delete for any persistence id with `cause`.
  pub fn fail_next_delete_with(&self, cause: TestKitError) {
    self.fail_next_n_deletes_with(1, cause);
  }

  /// Fails the next `n` snapshot deletes for any persistence id with `cause`.
  pub fn fail_next_n_deletes_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, SnapshotOperation::DeleteSnapshotByMeta(_) | SnapshotOperation::DeleteSnapshotsByCriteria(_))
    });
  }

  /// Reads back a snapshot that the user has not seen yet.
  fn read(&self, record: &SnapshotRecord) -> UserValue<Message> {
    let payload =
      self.serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest);
    UserValue::new(payload.expect("deserialize snapshot"))
  }

  fn wait_for(&self, max: Duration) -> ExpectationWait<'_> {
    ExpectationWait::new(&self.system, dilated(max), self.settings.poll_interval())
  }

  fn next_index(&self, persistence_id: &str) -> usize {
    self.indices.get(persistence_id).copied().unwrap_or(0)
  }
}
