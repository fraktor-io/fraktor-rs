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

/// What changes the state of the coordinator (`ShardCoordinator.scala:479-487`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CoordinatorDomainEvent<R, S> {
  /// A region has registered.
  ShardRegionRegistered(R),
  /// A region that only forwards messages has registered.
  ShardRegionProxyRegistered(R),
  /// A region has terminated, and its shards have no home any more.
  ShardRegionTerminated(R),
  /// A region that only forwards messages has terminated.
  ShardRegionProxyTerminated(R),
  /// A shard got its home.
  ShardHomeAllocated {
    /// The shard.
    shard: S,
    /// Its new home.
    region: R,
  },
  /// A shard has no home any more, because it moves.
  ShardHomeDeallocated(S),
  /// The coordinator has read its state.
  ShardCoordinatorInitialized,
}
