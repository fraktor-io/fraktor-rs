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

//! Reply to a [`super::DeleteSnapshots`] request.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_persistence_port::snapshot::SnapshotSelection;

/// Outcome of a [`super::DeleteSnapshots`] request (`SnapshotProtocol.scala:121,147-148`).
#[derive(Clone, Debug)]
pub enum DeleteSnapshotsResponse {
  /// All matching snapshots were deleted (`DeleteSnapshotsSuccess`).
  Success {
    /// Selection criteria from the request.
    criteria: SnapshotSelection,
  },
  /// Deleting the matching snapshots failed (`DeleteSnapshotsFailure`).
  Failure {
    /// Selection criteria from the request.
    criteria: SnapshotSelection,
    /// Failure cause.
    cause: ActorError,
  },
}
