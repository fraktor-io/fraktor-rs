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

//! Dynamic dispatch for snapshot stores.

use crate::{
  registry::RegistryFuture,
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};

/// Object-safe view of a [`SnapshotStorePort`]. Each operation boxes its future once.
pub trait ErasedSnapshotStore: Send + Sync + 'static {
  /// Dispatches [`SnapshotStorePort::load_snapshot`].
  fn load_snapshot_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> RegistryFuture<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  /// Dispatches [`SnapshotStorePort::save_snapshot`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::{registry::ErasedSnapshotStore, snapshot::SnapshotRecord};
  /// fn shared(store: &dyn ErasedSnapshotStore, snapshot: SnapshotRecord) {
  ///   drop(store.save_snapshot_erased(snapshot));
  /// }
  /// ```
  fn save_snapshot_erased(&mut self, snapshot: SnapshotRecord) -> RegistryFuture<'_, Result<(), SnapshotError>>;
  /// Dispatches [`SnapshotStorePort::delete_snapshot`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::registry::ErasedSnapshotStore;
  /// fn shared(store: &dyn ErasedSnapshotStore) {
  ///   drop(store.delete_snapshot_erased("orders", 1, Some(10)));
  /// }
  /// ```
  fn delete_snapshot_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> RegistryFuture<'a, Result<(), SnapshotError>>;
  /// Dispatches [`SnapshotStorePort::delete_snapshots`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::{registry::ErasedSnapshotStore, snapshot::SnapshotSelection};
  /// fn shared(store: &dyn ErasedSnapshotStore) {
  ///   drop(store.delete_snapshots_erased("orders", SnapshotSelection::latest()));
  /// }
  /// ```
  fn delete_snapshots_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> RegistryFuture<'a, Result<(), SnapshotError>>;
}

impl<S: SnapshotStorePort> ErasedSnapshotStore for S {
  fn load_snapshot_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> RegistryFuture<'a, Result<Option<SnapshotRecord>, SnapshotError>> {
    RegistryFuture::erase(self.load_snapshot(persistence_id, criteria))
  }

  fn save_snapshot_erased(&mut self, snapshot: SnapshotRecord) -> RegistryFuture<'_, Result<(), SnapshotError>> {
    RegistryFuture::erase(self.save_snapshot(snapshot))
  }

  fn delete_snapshot_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> RegistryFuture<'a, Result<(), SnapshotError>> {
    RegistryFuture::erase(self.delete_snapshot(persistence_id, sequence_nr, timestamp_millis))
  }

  fn delete_snapshots_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> RegistryFuture<'a, Result<(), SnapshotError>> {
    RegistryFuture::erase(self.delete_snapshots(persistence_id, criteria))
  }
}
