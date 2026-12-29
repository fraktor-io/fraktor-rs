// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A snapshot store that never answers a load (`EventSourcedBehaviorSpec.scala:69-94`).

use std::future::{pending, ready, Pending, Ready};

use fraktor_persistence_kernel::{extension::PluginSettings, snapshot::SnapshotStore};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};

/// The original also keeps the saved snapshots, which nothing can load.
struct SlowSnapshotStore;

impl SnapshotStorePort for SlowSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Pending<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    pending()
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

pub(crate) fn slow_snapshot_store() -> PluginSettings {
  PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| SlowSnapshotStore)))
}
