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

//! Where a remote reference sends a `Watch` or an `Unwatch`.

/// The way of a `Watch` or an `Unwatch` that a remote reference is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchRoute {
  /// The remote watcher watches on behalf of the watcher.
  RemoteWatcher,
  /// The message goes to the other system.
  Wire,
  /// Remote watch is off. The log tells that a watch was dropped.
  DropWithNotice,
  /// Remote watch is off, and so nothing was watched.
  DropSilently,
}

impl WatchRoute {
  /// Finds the way (`sendSystemMessage` and `isWatchIntercepted`, `RemoteActorRefProvider.scala:779-802`).
  ///
  /// `is_watch` tells a `Watch` from an `Unwatch`, and `is_own_watchee` a watch of the reference itself from one
  /// of a local actor by the reference. `is_by_remote_watcher` counts only when `has_remote_watcher`.
  #[must_use]
  pub const fn decide(
    is_watch: bool,
    is_own_watchee: bool,
    is_by_remote_watcher: bool,
    has_remote_watcher: bool,
  ) -> Self {
    if has_remote_watcher {
      if is_own_watchee && !is_by_remote_watcher {
        Self::RemoteWatcher
      } else {
        Self::Wire
      }
    } else if is_watch {
      Self::DropWithNotice
    } else {
      Self::DropSilently
    }
  }
}
