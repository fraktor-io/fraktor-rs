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

//! Value objects that select snapshots, bound the recovery replay of persistent actors and refuse their events.

mod persist_refusal;
mod recovery;
mod sequence_nr;
mod snapshot_selection_criteria;

#[cfg(test)]
#[path = "event_sourcing_test.rs"]
mod tests;

pub use persist_refusal::PersistRefusal;
pub use recovery::Recovery;
pub use sequence_nr::SequenceNr;
pub use snapshot_selection_criteria::SnapshotSelectionCriteria;
