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

//! Deterministic fault-injection events for [`crate::memory::InMemorySnapshotStore`].

use fraktor_persistence_port::snapshot::SnapshotError;

/// One-shot fault injected into the next matching [`crate::memory::InMemorySnapshotStore`] operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotFault {
  /// Fails the next `load_snapshot` call.
  LoadFail(SnapshotError),
  /// Fails the next `save_snapshot` call.
  SaveFail(SnapshotError),
  /// Fails the next `delete_snapshot` call.
  DeleteFail(SnapshotError),
  /// Fails the next `delete_snapshots` call.
  DeleteManyFail(SnapshotError),
}
