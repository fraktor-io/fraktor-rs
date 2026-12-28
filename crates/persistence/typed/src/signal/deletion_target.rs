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

//! Target of a snapshot deletion signal.

use fraktor_persistence_kernel_domain::event_sourcing::SnapshotSelectionCriteria;

use super::SnapshotMetadata;

/// Identifies whether a snapshot deletion targeted one snapshot or a selection range
/// (`EventSourcedSignal.scala:155-171`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeletionTarget {
  /// A single snapshot identified by its metadata.
  Individual(SnapshotMetadata),
  /// All snapshots matching the given selection criteria.
  Criteria(SnapshotSelectionCriteria),
}
