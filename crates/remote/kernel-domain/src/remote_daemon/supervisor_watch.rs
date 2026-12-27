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

//! When the daemon watches the supervisor of its children (`RemoteDaemon.scala:93-116`).

/// What the daemon does about its watch on a supervisor when a child comes or goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorWatch {
  /// Starts to watch the supervisor.
  Watch,
  /// Stops watching the supervisor.
  Unwatch,
  /// Leaves the watch as it is.
  Keep,
}

impl SupervisorWatch {
  /// A child is added (`addChildParentNeedsWatch`). `is_known` says that the supervisor has an entry.
  #[must_use]
  pub const fn on_added(is_known: bool) -> Self {
    if is_known {
      Self::Keep
    } else {
      Self::Watch
    }
  }

  /// A child is removed (`removeChildParentNeedsUnwatch`). `is_known` says that the supervisor had an
  /// entry, and `has_children_left` that the entry still has a child.
  #[must_use]
  pub const fn on_removed(is_known: bool, has_children_left: bool) -> Self {
    if is_known && !has_children_left {
      Self::Unwatch
    } else {
      Self::Keep
    }
  }
}
