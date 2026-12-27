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

use super::HostStatus;

/// What a rebalance needs to know about a member of the cluster, whether or not it hosts a region.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RebalanceMember {
  status: HostStatus,
  same_data_center: bool,
  unreachable: bool,
}

impl RebalanceMember {
  /// Creates the view of a member. `same_data_center` compares with the node that decides.
  pub const fn new(status: HostStatus, same_data_center: bool, unreachable: bool) -> Self {
    Self { status, same_data_center, unreachable }
  }

  /// Whether this member keeps a rebalance from starting: a member of the same data center that is unreachable
  /// could not acknowledge it, and one that joins should be up first (`ClusterShardAllocationMixin.scala:86-93`).
  pub const fn blocks_rebalance(self) -> bool {
    self.same_data_center && (self.unreachable || self.status.is_joining())
  }
}
