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

//! Sans-IO non-blocking snapshot store plugin SPI.

use crate::{
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection},
  PortCompletion,
};

/// Non-blocking snapshot store plugin contract for loading, saving, and deleting snapshots.
pub trait SnapshotStorePort: Send + Sync + 'static {
  /// Loads the newest snapshot for `persistence_id` matching `criteria`, if any.
  fn load_snapshot(
    &self,
    persistence_id: &str,
    criteria: SnapshotSelection,
    completion: PortCompletion<Result<Option<SnapshotRecord>, SnapshotError>>,
  );

  /// Persists `snapshot` to the snapshot store.
  fn save_snapshot(&self, snapshot: SnapshotRecord, completion: PortCompletion<Result<(), SnapshotError>>);

  /// Deletes a single snapshot identified by `persistence_id`, `sequence_nr`, and optional
  /// `timestamp_millis`.
  fn delete_snapshot(
    &self,
    persistence_id: &str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
    completion: PortCompletion<Result<(), SnapshotError>>,
  );

  /// Deletes all snapshots for `persistence_id` matching `criteria`.
  fn delete_snapshots(
    &self,
    persistence_id: &str,
    criteria: SnapshotSelection,
    completion: PortCompletion<Result<(), SnapshotError>>,
  );
}
