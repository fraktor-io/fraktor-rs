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

//! Why a snapshot is triggered after persisting events or completing recovery
//! (`BehaviorSetup.scala:45-48`).

/// Decides whether a snapshot follows persistence or recovery, and whether saving it triggers
/// retention deletions (`BehaviorSetup.SnapshotAfterPersist`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SnapshotAfterPersist {
  /// No snapshot is taken.
  NoSnapshot,
  /// Snapshot triggered by [`RetentionCriteria`](fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria);
  /// triggers event/snapshot deletion on save success.
  SnapshotWithRetention,
  /// Snapshot triggered by `snapshot_when` or post-recovery catch-up (`#2495`);
  /// deletes nothing on save success.
  SnapshotWithoutRetention,
}
