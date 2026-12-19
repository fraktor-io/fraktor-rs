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

//! Borrowing operations for a durable state store.

use crate::{
  durable_state::{DurableStateError, DurableStateRecord},
  PortFuture,
};

/// Durable state with optimistic revision checks. Reads may overlap. Each mutation
/// borrows the store exclusively until the caller finishes or drops the future.
/// Begin work on the first poll. Dropping a polled write does not imply rollback.
pub trait DurableStateStorePort: Send + Sync + 'static {
  /// Reads a record and its stored revision.
  type GetFuture<'a>: PortFuture<Output = Result<(Option<DurableStateRecord>, u64), DurableStateError>> + 'a
  where
    Self: 'a;
  /// Inserts or replaces a record.
  type UpsertFuture<'a>: PortFuture<Output = Result<(), DurableStateError>> + 'a
  where
    Self: 'a;
  /// Deletes a record with an optional revision check.
  type DeleteFuture<'a>: PortFuture<Output = Result<(), DurableStateError>> + 'a
  where
    Self: 'a;

  /// Returns `(Some(record), revision)` when present, `(None, revision)` after deletion at
  /// `revision`, and `(None, 0)` when never stored, matching Pekko `GetObjectResult`.
  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a>;

  /// Stores the record and its tag if `record.revision` is the stored revision plus one.
  /// Reject conflicting revisions with [`DurableStateError::RevisionConflict`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::durable_state::{DurableStateRecord, DurableStateStorePort};
  /// fn shared<S: DurableStateStorePort>(store: &S, record: DurableStateRecord) {
  ///   drop(store.upsert_object(record));
  /// }
  /// ```
  ///
  /// ```compile_fail,E0502
  /// use fraktor_persistence_port::durable_state::{DurableStateRecord, DurableStateStorePort};
  /// fn overlap<S: DurableStateStorePort>(store: &mut S, record: DurableStateRecord) {
  ///   let write = store.upsert_object(record);
  ///   drop(store.get_object("orders"));
  ///   drop(write);
  /// }
  /// ```
  fn upsert_object(&mut self, record: DurableStateRecord) -> Self::UpsertFuture<'_>;

  /// Deletes the record for `persistence_id`. A supplied revision must equal the stored
  /// revision plus one. Return [`DurableStateError::RevisionConflict`] on mismatch.
  /// `None` deletes without a revision check.
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::durable_state::DurableStateStorePort;
  /// fn shared<S: DurableStateStorePort>(store: &S) {
  ///   drop(store.delete_object("orders", None));
  /// }
  /// ```
  ///
  /// ```compile_fail,E0502
  /// use fraktor_persistence_port::durable_state::DurableStateStorePort;
  /// fn overlap<S: DurableStateStorePort>(store: &mut S) {
  ///   let delete = store.delete_object("orders", Some(2));
  ///   drop(store.get_object("orders"));
  ///   drop(delete);
  /// }
  /// ```
  fn delete_object<'a>(&'a mut self, persistence_id: &'a str, expected_revision: Option<u64>)
    -> Self::DeleteFuture<'a>;
}
