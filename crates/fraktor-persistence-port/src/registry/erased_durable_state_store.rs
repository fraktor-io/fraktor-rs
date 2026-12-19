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

//! Dynamic dispatch for durable state stores.

use crate::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  registry::RegistryFuture,
};

/// Object-safe view of a [`DurableStateStorePort`]. Each operation boxes its future once.
pub trait ErasedDurableStateStore: Send + Sync + 'static {
  /// Dispatches [`DurableStateStorePort::get_object`].
  fn get_object_erased<'a>(
    &'a self,
    persistence_id: &'a str,
  ) -> RegistryFuture<'a, Result<(Option<DurableStateRecord>, u64), DurableStateError>>;

  /// Dispatches [`DurableStateStorePort::upsert_object`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::{durable_state::DurableStateRecord, registry::ErasedDurableStateStore};
  /// fn shared(store: &dyn ErasedDurableStateStore, record: DurableStateRecord) {
  ///   drop(store.upsert_object_erased(record));
  /// }
  /// ```
  fn upsert_object_erased(&mut self, record: DurableStateRecord) -> RegistryFuture<'_, Result<(), DurableStateError>>;

  /// Dispatches [`DurableStateStorePort::delete_object`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::registry::ErasedDurableStateStore;
  /// fn shared(store: &dyn ErasedDurableStateStore) {
  ///   drop(store.delete_object_erased("orders", None));
  /// }
  /// ```
  fn delete_object_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    expected_revision: Option<u64>,
  ) -> RegistryFuture<'a, Result<(), DurableStateError>>;
}

impl<S: DurableStateStorePort> ErasedDurableStateStore for S {
  fn get_object_erased<'a>(
    &'a self,
    persistence_id: &'a str,
  ) -> RegistryFuture<'a, Result<(Option<DurableStateRecord>, u64), DurableStateError>> {
    RegistryFuture::erase(self.get_object(persistence_id))
  }

  fn upsert_object_erased(&mut self, record: DurableStateRecord) -> RegistryFuture<'_, Result<(), DurableStateError>> {
    RegistryFuture::erase(self.upsert_object(record))
  }

  fn delete_object_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    expected_revision: Option<u64>,
  ) -> RegistryFuture<'a, Result<(), DurableStateError>> {
    RegistryFuture::erase(self.delete_object(persistence_id, expected_revision))
  }
}
