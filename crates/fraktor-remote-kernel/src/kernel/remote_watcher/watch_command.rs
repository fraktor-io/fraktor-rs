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

//! Deferred watch or unwatch command captured while `AddressTerminated` is being published
//! (`RemoteWatcher.scala:49-50,159-160`).

use super::RemoteActorRefId;

/// Watch or unwatch command deferred during an active `AddressTerminated` publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchCommand {
  /// Deferred `WatchRemote(watchee, watcher)`.
  Watch {
    /// Remote actor to watch.
    watchee: RemoteActorRefId,
    /// Local watching actor.
    watcher: RemoteActorRefId,
  },
  /// Deferred `UnwatchRemote(watchee, watcher)`.
  Unwatch {
    /// Remote actor to unwatch.
    watchee: RemoteActorRefId,
    /// Local watching actor.
    watcher: RemoteActorRefId,
  },
}
