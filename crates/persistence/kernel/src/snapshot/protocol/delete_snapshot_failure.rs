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

//! Reply to a failed [`super::DeleteSnapshot`].

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use super::SnapshotMetadata;

/// Sent after failed deletion of one snapshot (`SnapshotProtocol.scala:138`).
#[derive(Clone, Debug)]
pub struct DeleteSnapshotFailure {
  /// Metadata of the snapshot that could not be deleted.
  pub metadata: SnapshotMetadata,
  /// Failure cause.
  pub cause: ActorError,
}
