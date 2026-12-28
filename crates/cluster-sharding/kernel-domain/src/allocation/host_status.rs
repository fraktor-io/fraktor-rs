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

/// The status of the member that hosts a region, as the cluster sees it (`Member.scala:243-251`).
///
/// The allocation strategies compare whole statuses and not only whether a member leaves
/// (`ClusterShardAllocationMixin.scala:50`), so every status has its own value here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HostStatus {
  /// The member has asked to join.
  Joining,
  /// The member takes part before the cluster has converged.
  WeaklyUp,
  /// The member is up.
  Up,
  /// The member has asked to leave.
  Leaving,
  /// The member has left and hands over.
  Exiting,
  /// The member was declared down.
  Down,
  /// The member is gone.
  Removed,
  /// The whole cluster prepares its shutdown.
  PreparingForShutdown,
  /// The whole cluster is ready for its shutdown.
  ReadyForShutdown,
}

impl HostStatus {
  /// Whether the member is on its way into the cluster (`ClusterShardAllocationMixin.scala:41`).
  pub const fn is_joining(self) -> bool {
    matches!(self, Self::Joining | Self::WeaklyUp)
  }

  /// Whether the member is on its way out of the cluster (`ClusterShardAllocationMixin.scala:42`).
  pub const fn is_leaving(self) -> bool {
    matches!(self, Self::Leaving | Self::Exiting | Self::Down)
  }
}
