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

use core::cmp::Ordering;

use super::HostStatus;

/// What decides which of two regions takes a new shard.
pub(super) struct Suitability {
  pub(super) status: HostStatus,
  pub(super) other_status: HostStatus,
  /// How the version of the second region compares with the one of the first (`ClusterShardAllocationMixin.scala:54`).
  /// The comparison may wrap, so this is not always the reverse of the other direction.
  pub(super) other_version: Ordering,
  pub(super) shards: usize,
  pub(super) other_shards: usize,
}

impl Suitability {
  /// `Less` when the first region is the better one (`ClusterShardAllocationMixin.scala:46-62`).
  ///
  /// Two members with different statuses compare by whether they leave, and by nothing else. Because of that, the
  /// comparison is not a consistent order of three regions.
  pub(super) fn compare(&self) -> Ordering {
    if self.status != self.other_status {
      return match (self.status.is_leaving(), self.other_status.is_leaving()) {
        | (false, true) => Ordering::Less,
        | (true, false) => Ordering::Greater,
        | _ => Ordering::Equal,
      };
    }
    match self.other_version {
      | Ordering::Less => Ordering::Less,
      | Ordering::Greater => Ordering::Greater,
      | Ordering::Equal if self.shards < self.other_shards => Ordering::Less,
      | Ordering::Equal if self.shards > self.other_shards => Ordering::Greater,
      | Ordering::Equal => Ordering::Equal,
    }
  }
}
