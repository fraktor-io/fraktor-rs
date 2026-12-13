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

//! The kinds of router configuration that `withFallback` tells apart.

/// The kind of a router configuration, as its `withFallback` treats it.
///
/// Pekko's `RouterConfig.withFallback` is overridden by kind: `NoRouter`,
/// the pools that mix in `PoolOverrideUnsetConfig`, `BalancingPool`, the
/// consistent-hashing pool and group, and the default `this` that
/// `FromConfig`, the other groups and a user's router keep.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum RouterFamily {
  /// `NoRouter` (`RouterConfig.scala:367-382`).
  NoRouter,
  /// A pool that mixes in `PoolOverrideUnsetConfig` other than the
  /// consistent-hashing one: round-robin, random, smallest-mailbox,
  /// broadcast, scatter-gather and tail-chopping.
  Pool,
  /// `BalancingPool` (`Balancing.scala:151-165`).
  BalancingPool,
  /// `ConsistentHashingPool` (`ConsistentHashing.scala:357-361`).
  ConsistentHashingPool,
  /// `FromConfig`, a `Pool` that keeps the default `withFallback`
  /// (`RouterConfig.scala:305-309`).
  FromConfig,
  /// A group other than the consistent-hashing one.
  Group,
  /// `ConsistentHashingGroup` (`ConsistentHashing.scala:427-431`).
  ConsistentHashingGroup,
  /// A router the user writes, which keeps the default `withFallback`.
  Custom,
}

impl RouterFamily {
  /// Whether the kind is a `Pool`, the kind `overrideUnsetConfig` takes
  /// the unset strategy and resizer from (`RouterConfig.scala:120-121`).
  #[must_use]
  pub const fn is_pool(self) -> bool {
    matches!(self, Self::Pool | Self::BalancingPool | Self::ConsistentHashingPool | Self::FromConfig)
  }
}
