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

//! Default snapshot store used when no snapshot store plugin is configured
//! (`NoSnapshotStore.scala:26-49`).

use core::future::{ready, Ready};

use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

const NO_SNAPSHOT_STORE_MESSAGE: &str = "No snapshot store configured!";

/// Used as the default snapshot store when no other store is configured
/// (`NoSnapshotStore.scala:26-49`).
///
/// Loading always succeeds with `None`, while saving or deleting fails with
/// `"No snapshot store configured!"`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSnapshotStore;

impl NoSnapshotStore {
  /// Creates a [`NoSnapshotStore`].
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl SnapshotStorePort for NoSnapshotStore {
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _persistence_id: &'a str, _criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, _snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Err(SnapshotError::Unavailable(NO_SNAPSHOT_STORE_MESSAGE.into())))
  }

  fn delete_snapshot<'a>(
    &'a self,
    _persistence_id: &'a str,
    _sequence_nr: u64,
    _timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    ready(Err(SnapshotError::Unavailable(NO_SNAPSHOT_STORE_MESSAGE.into())))
  }

  fn delete_snapshots<'a>(
    &'a self,
    _persistence_id: &'a str,
    _criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    ready(Err(SnapshotError::Unavailable(NO_SNAPSHOT_STORE_MESSAGE.into())))
  }
}
