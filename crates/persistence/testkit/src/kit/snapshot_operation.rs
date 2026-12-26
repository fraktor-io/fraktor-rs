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

//! Snapshot store operations intercepted by [`ProcessingPolicy`](super::ProcessingPolicy)
//! (`SnapshotStorage.scala`).

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_persistence_kernel::snapshot::protocol::{SelectedSnapshot, SnapshotMetadata};
use fraktor_persistence_port::snapshot::SnapshotSelection;

/// Snapshot store operation inspected by [`crate::kit::SnapshotTestKit`] policies.
#[derive(Clone)]
pub enum SnapshotOperation {
  /// Saving a snapshot (`WriteSnapshot`).
  WriteSnapshot {
    /// Metadata of the snapshot being saved.
    metadata: SnapshotMetadata,
    /// Snapshot payload.
    snapshot: Message,
  },
  /// Loading a snapshot matching `criteria` (`ReadSnapshot`).
  ReadSnapshot {
    /// Selection criteria requested by the persistent actor.
    criteria: SnapshotSelection,
    /// Snapshot selected from storage prior to policy evaluation.
    snapshot: Option<SelectedSnapshot>,
  },
  /// Deleting a single snapshot by metadata (`DeleteSnapshotByMeta`).
  DeleteSnapshotByMeta(SnapshotMetadata),
  /// Deleting all snapshots matching `criteria` (`DeleteSnapshotsByCriteria`).
  DeleteSnapshotsByCriteria(SnapshotSelection),
}
