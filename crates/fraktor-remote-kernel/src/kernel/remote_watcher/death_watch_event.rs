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

//! Observable events emitted by [`super::RemoteDeathWatch`]
//! (`RemoteDeathWatchSpec.scala:70-121`).

use alloc::string::String;

use fraktor_actor_kernel_domain::actor::Address;

use super::RemoteActorRefId;

/// Event emitted by [`super::RemoteDeathWatch`] for local watchers and `Identify` callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeathWatchEvent {
  /// Warning-level detection of an unreachable remote address.
  DetectedUnreachable {
    /// Unreachable remote node address.
    address: Address,
  },
  /// The association to `address` must be quarantined for the learned peer `uid`.
  Quarantine {
    /// Unreachable remote node address.
    address: Address,
    /// Peer system UID learned from heartbeat responses.
    uid: u64,
  },
  /// Quarantine was skipped because the peer UID was never learned.
  QuarantineIgnoredUnknownUid {
    /// Remote node address whose quarantine was skipped.
    address: Address,
  },
  /// `Terminated` notification delivered to a local watcher.
  Terminated {
    /// Local watching actor.
    watcher: RemoteActorRefId,
    /// Terminated remote actor.
    watchee: RemoteActorRefId,
    /// Whether the watchee's existence was confirmed before termination.
    existence_confirmed: bool,
    /// Whether termination was triggered by `AddressTerminated`.
    address_terminated: bool,
  },
  /// `ActorIdentity` reply for a pending remote `Identify` request.
  ActorIdentity {
    /// Correlation identifier supplied with `Identify`.
    correlation_id: String,
    /// Resolved actor reference, or `None` when unreachable / unknown host.
    actor_ref: Option<RemoteActorRefId>,
  },
}
