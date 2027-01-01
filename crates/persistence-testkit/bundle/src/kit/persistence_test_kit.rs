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

//! Actor-backed `PersistenceTestKit` matching Apache Pekko v2.0.0
//! `persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/
//! PersistenceTestKit.scala:440-552`.

use std::{any::type_name, collections::BTreeMap, fmt::Debug, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::{ActorSystem, WeakActorSystem},
  drop_one_by_one::DropOneByOne,
  message::Message,
  serialization::{Serialization, SerializationExtension},
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup},
};
use fraktor_persistence_port::journal::JournalRecord;

use super::{
  event_storage::{EventStorage, InMemStorageExtension},
  expectation_wait::ExpectationWait,
  JournalOperation, PersistenceTestKitPlugin, PersistenceTestKitSettings, ProcessingPolicy, ProcessingResult,
  TestKitError,
};
use crate::dilated;

/// Actor-backed testkit for inspecting persisted events, preloading recovery streams, and
/// injecting journal failures/rejections against a live [`ActorSystem`]
/// (`PersistenceTestKit.scala:440-552`).
pub struct PersistenceTestKit {
  system: WeakActorSystem,
  storage: Arc<EventStorage>,
  serialization: KernelArc<Serialization>,
  settings: PersistenceTestKitSettings,
  indices: BTreeMap<String, usize>,
}

impl PersistenceTestKit {
  /// Creates a [`PersistenceTestKit`] attached to the default testkit journal
  /// ([`PersistenceTestKitPlugin::PLUGIN_ID`]) with default [`PersistenceTestKitSettings`].
  ///
  /// # Errors
  ///
  /// Returns [`TestKitError::PluginNotConfigured`] when the testkit journal plugin is not
  /// registered on `system`.
  pub fn new(system: &ActorSystem) -> Result<Self, TestKitError> {
    Self::with_plugin_id(system, PersistenceTestKitPlugin::PLUGIN_ID, PersistenceTestKitSettings::new())
  }

  /// Creates a [`PersistenceTestKit`] attached to [`PersistenceTestKitPlugin::PLUGIN_ID`] with
  /// custom [`PersistenceTestKitSettings`].
  ///
  /// # Errors
  ///
  /// Returns [`TestKitError::PluginNotConfigured`] when the testkit journal plugin is not
  /// registered on `system`.
  pub fn with_settings(system: &ActorSystem, settings: PersistenceTestKitSettings) -> Result<Self, TestKitError> {
    Self::with_plugin_id(system, PersistenceTestKitPlugin::PLUGIN_ID, settings)
  }

  /// Creates a [`PersistenceTestKit`] attached to a custom journal `plugin_id` registered on
  /// `system` (`MultipleJournalsSpec`).
  ///
  /// An empty `plugin_id` stands for the default journal of `system`.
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
      .journal_for(plugin_id)
      .map_err(|err| TestKitError::PluginNotConfigured { plugin_id: plugin_id.to_owned(), reason: err.to_string() })?;
    let serialization =
      system.extension(&SerializationExtension).map_err(|err| TestKitError::Extension(err.to_string()))?;
    let ext = InMemStorageExtension::get(&weak).map_err(|err| TestKitError::Extension(err.to_string()))?;
    // The plugin actor stores under the resolved path, so an empty id has to name the default here, too.
    let storage = if plugin_id.is_empty() {
      let default =
        weak.read_setup(|setup| setup.get::<PersistenceSetup>().map(|setup| setup.default_journal().to_owned()));
      ext.storage_for(&default.flatten().unwrap_or_default())
    } else {
      ext.storage_for(plugin_id)
    };
    Ok(Self { system: weak, storage, serialization, settings, indices: BTreeMap::new() })
  }

  /// Preloads `events` into the journal for `persistence_id` so subsequent actors recover them,
  /// advancing the expectation cursor past the preloaded events
  /// (`PersistenceTestKit.scala:511-514`).
  ///
  /// # Panics
  ///
  /// Panics if any event payload cannot be serialized by the actor system's [`Serialization`].
  pub fn persist_for_recovery(&mut self, persistence_id: &str, events: Vec<Message>) {
    let start_seq = self.storage.next_sequence_nr(persistence_id);
    let count = events.len();
    let mut records = Vec::with_capacity(count);
    let pid: KernelArc<str> = KernelArc::from(persistence_id);
    let writer = KernelArc::from("persistence-testkit");
    for (offset, payload) in DropOneByOne(events).into_iter().enumerate() {
      let repr = UserValue::new(PersistentRepr {
        persistence_id: KernelArc::clone(&pid),
        sequence_nr: start_seq.saturating_add(offset as u64),
        writer_uuid: KernelArc::clone(&writer),
        timestamp_millis: 0,
        manifest: KernelArc::default(),
        tags: Vec::new(),
        deleted: false,
        payload,
        sender: None,
      });
      let record = repr.to_journal_record(&self.serialization).expect("serialize recovery event");
      records.push(record);
    }
    self.storage.add_records(persistence_id, records);
    let next = self.next_index(persistence_id).saturating_add(count);
    self.indices.insert(persistence_id.to_owned(), next);
  }

  /// Returns all events currently stored in the journal for `persistence_id`
  /// (`PersistenceTestKit.scala:516-517`).
  ///
  /// # Panics
  ///
  /// Panics if a stored record cannot be deserialized.
  #[must_use]
  pub fn persisted_in_storage(&self, persistence_id: &str) -> Vec<Message> {
    let mut events = DropOneByOne(Vec::new());
    for record in self.storage.read_all(persistence_id) {
      let repr = PersistentRepr::from_journal_record(&record, &self.serialization).expect("deserialize stored event");
      events.push(repr.payload);
    }
    events.into_inner()
  }

  /// Asserts that the next persisted event for `persistence_id` equals `expected` within the
  /// configured `assert_timeout` (`TestOps.scala:142-160`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the deadline, has a different type, or does not equal
  /// `expected`.
  pub fn expect_next_persisted<T>(&mut self, persistence_id: &str, expected: T) -> T
  where
    T: Clone + PartialEq + Debug + Send + Sync + 'static,
  {
    self.expect_next_persisted_with_timeout(persistence_id, expected, self.settings.assert_timeout())
  }

  /// Asserts that the next persisted event for `persistence_id` equals `expected` within
  /// `dilated(max)`. Does not advance the cursor on mismatch (`TestOps.scala:151-160`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before `dilated(max)`, has a different type, or does not equal
  /// `expected`.
  pub fn expect_next_persisted_with_timeout<T>(&mut self, persistence_id: &str, expected: T, max: Duration) -> T
  where
    T: Clone + PartialEq + Debug + Send + Sync + 'static,
  {
    let expected = UserValue::new(expected);
    let next_idx = self.next_index(persistence_id);
    let record = self
      .wait_for(max)
      .until(|| self.storage.record_at(persistence_id, next_idx))
      .into_inner()
      .unwrap_or_else(|| panic!("Failed to persist {:?} for [{persistence_id}], got None instead", *expected));
    let repr = self.read(&record);
    let actual = repr.payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
      panic!(
        "Failed to persist {:?} for [{persistence_id}], expected type [{}] but got [{}]",
        *expected,
        type_name::<T>(),
        repr.payload.payload_type_name()
      )
    });
    let actual = UserValue::new(actual);
    assert_eq!(*actual, *expected, "Failed to persist {:?}, got {:?} instead", *expected, *actual);
    self.indices.insert(persistence_id.to_owned(), next_idx + 1);
    actual.into_inner()
  }

  /// Asserts that the next persisted event for `persistence_id` has type `T` within the configured
  /// `assert_timeout` (`TestOps.scala:166-191`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the deadline or the event does not downcast to `T`.
  pub fn expect_next_persisted_type<T>(&mut self, persistence_id: &str) -> T
  where
    T: Clone + Send + Sync + 'static,
  {
    self.expect_next_persisted_type_with_timeout(persistence_id, self.settings.assert_timeout())
  }

  /// Asserts that the next persisted event for `persistence_id` has type `T` within
  /// `dilated(max)`. Does not advance the cursor on mismatch.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before `dilated(max)` or the event does not downcast to `T`.
  pub fn expect_next_persisted_type_with_timeout<T>(&mut self, persistence_id: &str, max: Duration) -> T
  where
    T: Clone + Send + Sync + 'static,
  {
    let next_idx = self.next_index(persistence_id);
    let record = self
      .wait_for(max)
      .until(|| self.storage.record_at(persistence_id, next_idx))
      .into_inner()
      .unwrap_or_else(|| panic!("Expected [{}] for [{persistence_id}] but got no event", type_name::<T>()));
    let repr = self.read(&record);
    let value = repr.payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
      panic!(
        "Expected [{}] for [{persistence_id}] but got unexpected [{}]",
        type_name::<T>(),
        repr.payload.payload_type_name()
      )
    });
    self.indices.insert(persistence_id.to_owned(), next_idx + 1);
    value
  }

  /// Asserts that no further event is persisted for `persistence_id` during the configured
  /// `assert_timeout` (`TestOps.scala:196-211`).
  ///
  /// # Panics
  ///
  /// Panics if an event is already present or arrives during the assertion window.
  pub fn expect_nothing_persisted(&self, persistence_id: &str) {
    self.expect_nothing_persisted_with_timeout(persistence_id, self.settings.assert_timeout());
  }

  /// Asserts that no further event is persisted for `persistence_id` during `dilated(max)`.
  ///
  /// # Panics
  ///
  /// Panics if an event is already present or arrives before `dilated(max)` elapses.
  pub fn expect_nothing_persisted_with_timeout(&self, persistence_id: &str, max: Duration) {
    let next_idx = self.next_index(persistence_id);
    if let Some(found) = self.wait_for(max).until(|| self.storage.record_at(persistence_id, next_idx)).into_inner() {
      panic!("Found persisted event at seqNr {} for [{persistence_id}], but expected None instead", found.sequence_nr);
    }
  }

  /// Receives the next `count` persisted events of type `T` for `persistence_id` within the
  /// configured `assert_timeout` (`TestOps.scala:217-263`).
  ///
  /// # Panics
  ///
  /// Panics if fewer than `count` events arrive before the deadline or any event does not match
  /// `T`.
  pub fn receive_persisted<T>(&mut self, persistence_id: &str, count: usize) -> Vec<T>
  where
    T: Clone + Send + Sync + 'static,
  {
    self.receive_persisted_with_timeout(persistence_id, count, self.settings.assert_timeout())
  }

  /// Receives the next `count` persisted events of type `T` for `persistence_id` within
  /// `dilated(max)`. Does not advance the cursor on failure.
  ///
  /// # Panics
  ///
  /// Panics if fewer than `count` events arrive before `dilated(max)` or any event does not match
  /// `T`.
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
      "Could read only {} events for [{persistence_id}] instead of expected {count}",
      records.len()
    );
    let mut typed = DropOneByOne(Vec::with_capacity(count));
    for record in &records {
      let repr = self.read(record);
      let value = repr.payload.downcast_ref::<T>().cloned().unwrap_or_else(|| {
        panic!(
          "Persisted event for [{persistence_id}] has type [{}], expected [{}]",
          repr.payload.payload_type_name(),
          type_name::<T>()
        )
      });
      typed.push(value);
    }
    self.indices.insert(persistence_id.to_owned(), next_idx + count);
    typed.into_inner()
  }

  /// Clears all stored events and sequence numbers (`TestOps.scala:276-279`).
  pub fn clear_all(&mut self) {
    self.storage.clear_all();
    self.indices.clear();
  }

  /// Clears stored events and sequence numbers for `persistence_id` (`TestOps.scala:287-290`).
  pub fn clear_by_persistence_id(&mut self, persistence_id: &str) {
    self.storage.remove_key(persistence_id);
    self.indices.remove(persistence_id);
  }

  /// Clears stored events for all persistence ids while preserving highest sequence numbers
  /// (`TestOps.scala:302-305`).
  pub fn clear_all_preserving_seq_numbers(&mut self) {
    self.storage.clear_all_preserving_seq_numbers();
    self.indices.clear();
  }

  /// Clears stored events for `persistence_id` while preserving its highest sequence number
  /// (`TestOps.scala:313-316`).
  pub fn clear_by_persistence_id_preserving_seq_numbers(&mut self, persistence_id: &str) {
    self.storage.clear_key_preserving_seq_number(persistence_id);
    self.indices.remove(persistence_id);
  }

  /// Replaces the active journal processing policy (`TestOps.scala:111-116`).
  pub fn with_policy(&self, policy: Arc<dyn ProcessingPolicy<JournalOperation>>) -> &Self {
    self.storage.set_policy(policy);
    self
  }

  /// Resets the journal processing policy back to `PassAll` (`TestOps.scala:121`).
  pub fn reset_policy(&self) {
    self.storage.reset_policy();
  }

  /// Fails the next `n` journal operations that `cond` matches with `cause`
  /// (`failNextNOpsCond`, `TestOps.scala:87-91`).
  pub fn fail_next_n_ops_cond_with(
    &self,
    cond: impl Fn(&str, &JournalOperation) -> bool + Send + Sync + 'static,
    n: usize,
    cause: TestKitError,
  ) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), cond);
  }

  /// Rejects the next `n` journal operations that `cond` matches with `cause`
  /// (`rejectNextNOpsCond`, `TestOps.scala:44-48`).
  pub fn reject_next_n_ops_cond_with(
    &self,
    cond: impl Fn(&str, &JournalOperation) -> bool + Send + Sync + 'static,
    n: usize,
    cause: TestKitError,
  ) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::Reject(cause), cond);
  }

  /// Fails the next `n` journal operations of any kind with `cause`.
  pub fn fail_next_n_ops_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, _| true);
  }

  /// Fails the next `n` journal operations of any kind with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_n_ops(&self, n: usize) {
    self.fail_next_n_ops_with(n, TestKitError::ExpectedFailure);
  }

  /// Rejects the next `n` journal operations of any kind with `cause`.
  pub fn reject_next_n_ops_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::Reject(cause), |_, _| true);
  }

  /// Rejects the next `n` journal operations of any kind with [`TestKitError::ExpectedRejection`].
  pub fn reject_next_n_ops(&self, n: usize) {
    self.reject_next_n_ops_with(n, TestKitError::ExpectedRejection);
  }

  /// Fails the next write operation for any persistence id with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_persisted(&self) {
    self.fail_next_n_persisted_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next write operation for any persistence id with `cause`.
  pub fn fail_next_persisted_with(&self, cause: TestKitError) {
    self.fail_next_n_persisted_with(1, cause);
  }

  /// Fails the next `n` write operations for any persistence id with `cause`.
  pub fn fail_next_n_persisted_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, JournalOperation::WriteEvents(_))
    });
  }

  /// Fails the next `n` write operations for `persistence_id` with `cause`.
  pub fn fail_next_n_persisted_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), move |pid, op| {
      pid == target && matches!(op, JournalOperation::WriteEvents(_))
    });
  }

  /// Fails the next write operation for `persistence_id` with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_persisted_for(&self, persistence_id: &str) {
    self.fail_next_n_persisted_for_with(persistence_id, 1, TestKitError::ExpectedFailure);
  }

  /// Rejects the next write operation for any persistence id with
  /// [`TestKitError::ExpectedRejection`].
  pub fn reject_next_persisted(&self) {
    self.reject_next_n_persisted_with(1, TestKitError::ExpectedRejection);
  }

  /// Rejects the next write operation for any persistence id with `cause`.
  pub fn reject_next_persisted_with(&self, cause: TestKitError) {
    self.reject_next_n_persisted_with(1, cause);
  }

  /// Rejects the next `n` write operations for any persistence id with `cause`.
  pub fn reject_next_n_persisted_with(&self, n: usize, cause: TestKitError) {
    self
      .storage
      .policy()
      .push_counted_cond(n, ProcessingResult::Reject(cause), |_, op| matches!(op, JournalOperation::WriteEvents(_)));
  }

  /// Rejects the next `n` write operations for `persistence_id` with `cause`.
  pub fn reject_next_n_persisted_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::Reject(cause), move |pid, op| {
      pid == target && matches!(op, JournalOperation::WriteEvents(_))
    });
  }

  /// Fails the next read/recovery operation for any persistence id with
  /// [`TestKitError::ExpectedFailure`].
  pub fn fail_next_read(&self) {
    self.fail_next_n_reads_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next read/recovery operation for any persistence id with `cause`.
  pub fn fail_next_read_with(&self, cause: TestKitError) {
    self.fail_next_n_reads_with(1, cause);
  }

  /// Fails the next `n` read/recovery operations for any persistence id with `cause`.
  pub fn fail_next_n_reads_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, JournalOperation::ReadEvents(_) | JournalOperation::ReadSeqNum)
    });
  }

  /// Fails the next read/recovery operation for `persistence_id` with
  /// [`TestKitError::ExpectedFailure`].
  pub fn fail_next_read_for(&self, persistence_id: &str) {
    self.fail_next_n_reads_for_with(persistence_id, 1, TestKitError::ExpectedFailure);
  }

  /// Fails the next `n` read/recovery operations for `persistence_id` with `cause`.
  pub fn fail_next_n_reads_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), move |pid, op| {
      pid == target && matches!(op, JournalOperation::ReadEvents(_) | JournalOperation::ReadSeqNum)
    });
  }

  /// Fails the next delete operation for any persistence id with [`TestKitError::ExpectedFailure`].
  pub fn fail_next_delete(&self) {
    self.fail_next_n_deletes_with(1, TestKitError::ExpectedFailure);
  }

  /// Fails the next delete operation for any persistence id with `cause`.
  pub fn fail_next_delete_with(&self, cause: TestKitError) {
    self.fail_next_n_deletes_with(1, cause);
  }

  /// Fails the next `n` delete operations for any persistence id with `cause`.
  pub fn fail_next_n_deletes_with(&self, n: usize, cause: TestKitError) {
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), |_, op| {
      matches!(op, JournalOperation::DeleteEvents(_))
    });
  }

  /// Fails the next `n` delete operations for `persistence_id` with `cause`.
  pub fn fail_next_n_deletes_for_with(&self, persistence_id: &str, n: usize, cause: TestKitError) {
    let target = persistence_id.to_owned();
    self.storage.policy().push_counted_cond(n, ProcessingResult::StorageFailure(cause), move |pid, op| {
      pid == target && matches!(op, JournalOperation::DeleteEvents(_))
    });
  }

  /// Reads back an event that the user has not seen yet.
  fn read(&self, record: &JournalRecord) -> UserValue<PersistentRepr> {
    UserValue::new(PersistentRepr::from_journal_record(record, &self.serialization).expect("deserialize event"))
  }

  fn wait_for(&self, max: Duration) -> ExpectationWait<'_> {
    ExpectationWait::new(&self.system, dilated(max), self.settings.poll_interval())
  }

  fn next_index(&self, persistence_id: &str) -> usize {
    self.indices.get(persistence_id).copied().unwrap_or(0)
  }
}
