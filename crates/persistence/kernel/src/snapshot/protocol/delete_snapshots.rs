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

//! Request to delete all snapshots matching criteria.

use alloc::string::String;

use fraktor_persistence_port::snapshot::SnapshotSelection;

/// Instructs a snapshot store to delete all snapshots matching `criteria`
/// (`SnapshotProtocol.scala:305`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteSnapshots {
  /// Persistent actor identifier.
  pub persistence_id: String,
  /// Selection criteria for snapshots to delete.
  pub criteria: SnapshotSelection,
}
