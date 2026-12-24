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

//! Request to load a snapshot.

use alloc::string::String;

use fraktor_persistence_port::snapshot::SnapshotSelection;

/// Instructs a snapshot store to load a snapshot (`SnapshotProtocol.scala:268-269`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadSnapshot {
  /// Persistent actor identifier.
  pub persistence_id: String,
  /// Selection criteria for the snapshot.
  pub criteria: SnapshotSelection,
  /// Inclusive upper sequence-number bound for recovery.
  pub to_sequence_nr: u64,
}
