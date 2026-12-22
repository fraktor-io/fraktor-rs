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

//! Sans-IO outbound effects produced by [`super::RemoteWatcher`] (`RemoteWatcher.scala:152-342`).

use fraktor_actor_kernel_domain::actor::Address;

use super::RemoteActorRefId;

/// Outbound command or notification emitted by [`super::RemoteWatcher`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatcherEffect {
  /// Send an `ArteryHeartbeat` probe to the remote node's `RemoteWatcher`.
  SendHeartbeat {
    /// Destination remote node address.
    address: Address,
  },
  /// Schedule an `ExpectedFirstHeartbeat` timer for a node receiving its first probe.
  ScheduleExpectedFirstHeartbeat {
    /// Destination remote node address.
    address: Address,
  },
  /// Send a `Watch` system message from `RemoteWatcher` to `watchee`.
  SendWatch {
    /// Remote actor being watched.
    watchee: RemoteActorRefId,
  },
  /// Send an `Unwatch` system message from `RemoteWatcher` to `watchee`.
  SendUnwatch {
    /// Remote actor no longer watched.
    watchee: RemoteActorRefId,
  },
  /// Re-send `Watch` to `watchee` after learning or observing a changed remote system UID.
  ReWatch {
    /// Remote actor to re-watch.
    watchee: RemoteActorRefId,
  },
  /// Quarantine a node deemed unreachable (`uid` is `None` when no heartbeat response arrived).
  Quarantine {
    /// Unreachable remote node address.
    address: Address,
    /// Known remote system UID, if any.
    uid: Option<u64>,
    /// Whether the quarantine is harmless.
    harmless: bool,
  },
  /// Publish `AddressTerminated(address)` to the local `AddressTerminatedTopic`.
  PublishAddressTerminated {
    /// Unreachable remote node address.
    address: Address,
  },
  /// Forward a `DeathWatchNotification` to a local watcher when `watchee` terminates normally.
  NotifyTerminated {
    /// Local watcher to notify.
    watcher: RemoteActorRefId,
    /// Terminated remote actor.
    watchee: RemoteActorRefId,
    /// Whether the remote actor's existence was confirmed.
    existence_confirmed: bool,
    /// Whether termination resulted from `AddressTerminated`.
    address_terminated: bool,
  },
}
