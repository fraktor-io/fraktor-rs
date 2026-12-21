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

//! Outcomes produced by [`crate::durable_state::DurableStateCoordinator`].

use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord};

use super::DurableStateChange;

/// Result of a coordinated durable-state read, write, timeout, or late reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableStateOutcome {
  /// State loaded from the store: `(None, 0)` when missing and `(None, revision)` after deletion.
  Loaded {
    /// Stored durable state record, or `None` when missing or deleted.
    record: Option<DurableStateRecord>,
    /// Stored revision number (`0` when never stored).
    revision: u64,
  },
  /// Upsert accepted at `revision`, emitting a tagged [`DurableStateChange`].
  Upserted {
    /// Accepted revision number.
    revision: u64,
    /// Tagged change emitted for read-side consumers.
    change: DurableStateChange,
  },
  /// Deletion accepted at `revision`, preserving the tombstone revision and emitting a tagged change.
  Deleted {
    /// Accepted tombstone revision number.
    revision: u64,
    /// Tagged deletion change emitted for read-side consumers.
    change: DurableStateChange,
  },
  /// Optimistic CAS revision conflict rejected deterministically without advancing revision or emitting a change.
  RevisionConflict {
    /// Next revision required for the operation to succeed.
    expected: u64,
    /// Stale or gapped revision supplied by the caller.
    actual: u64,
  },
  /// A pending write timed out before settlement; retrying requires a reconciling read first.
  UncertainTimeout {
    /// Incarnation that issued the timed-out write.
    incarnation: u64,
    /// Request identifier of the timed-out write.
    request_id: u64,
  },
  /// A non-conflict store error occurred.
  StoreFailed(DurableStateError),
  /// A late reply from an older incarnation or superseded request was ignored without mutating state.
  StaleResultIgnored {
    /// Incarnation carried by the stale reply.
    incarnation: u64,
    /// Request identifier carried by the stale reply.
    request_id: u64,
  },
}
