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

//! Time limits of supervised storage calls.

use core::time::Duration;

use crate::OperationTimeout;

/// Time limit of each kind of storage call.
///
/// [`Self::default`] has the limits of Pekko v2.0.0 (`persistence/src/main/resources/reference.conf`).
/// A call that reaches its limit fails, but the store may still finish it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OperationTimeouts {
  /// Journal writes, deletions and reads of the highest sequence number
  /// (`journal-plugin-fallback.circuit-breaker.call-timeout`).
  pub journal: OperationTimeout,
  /// Snapshot loads, saves and deletions
  /// (`snapshot-store-plugin-fallback.circuit-breaker.call-timeout`).
  pub snapshot: OperationTimeout,
  /// One page of replayed events (`journal-plugin-fallback.recovery-event-timeout`).
  ///
  /// As in Pekko, it counts from the request, and it also limits the snapshot load and the read of the highest
  /// sequence number in a recovery, next to their own limits.
  pub replay: OperationTimeout,
  /// Reads of a durable state, from the request (`state-plugin-fallback.recovery-timeout`).
  pub state_recovery: OperationTimeout,
  /// Writes and deletions of a durable state, which Pekko does not limit.
  pub state_write: OperationTimeout,
}

impl OperationTimeouts {
  /// Applies `timeout` to every kind of call.
  #[must_use]
  pub const fn uniform(timeout: OperationTimeout) -> Self {
    Self { journal: timeout, snapshot: timeout, replay: timeout, state_recovery: timeout, state_write: timeout }
  }
}

impl Default for OperationTimeouts {
  fn default() -> Self {
    Self {
      journal: OperationTimeout::After(Duration::from_secs(10)),
      snapshot: OperationTimeout::After(Duration::from_secs(20)),
      replay: OperationTimeout::After(Duration::from_secs(30)),
      state_recovery: OperationTimeout::After(Duration::from_secs(30)),
      state_write: OperationTimeout::Unlimited,
    }
  }
}
