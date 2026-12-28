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

//! Where shards go: the comparison of regions, the conditions of a rebalance, and both least-shard strategies.

mod deprecated_least_shard_allocation_strategy;
mod host_status;
mod insertion;
mod least_shard_allocation_strategy;
mod rebalance_member;
mod rebalance_round;
mod region_entry;
mod relative_limit;
mod suitability;
mod version_order;

pub use deprecated_least_shard_allocation_strategy::DeprecatedLeastShardAllocationStrategy;
pub use host_status::HostStatus;
pub use least_shard_allocation_strategy::LeastShardAllocationStrategy;
pub use rebalance_member::RebalanceMember;
pub use region_entry::RegionEntry;
pub use version_order::VersionOrder;
