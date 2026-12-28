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

use core::{
  error::Error,
  fmt::{self, Debug},
};

/// An event does not fit the state of the coordinator (`ShardCoordinator.scala:524-560`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CoordinatorStateError<R, S> {
  /// The region is registered already (`:526`).
  RegionAlreadyRegistered(R),
  /// The proxy is registered already (`:529`).
  RegionProxyAlreadyRegistered(R),
  /// The region is not registered, so it cannot terminate or take a shard (`:532`, `:540`).
  RegionNotRegistered(R),
  /// The proxy is not registered, so it cannot terminate (`:537`).
  RegionProxyNotRegistered(R),
  /// The shard has a home already (`:541`).
  ShardAlreadyAllocated(S),
  /// The shard has no home (`:549`).
  ShardNotAllocated(S),
}

impl<R: Debug, S: Debug> fmt::Display for CoordinatorStateError<R, S> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::RegionAlreadyRegistered(region) => write!(f, "Region {region:?} already registered"),
      | Self::RegionProxyAlreadyRegistered(proxy) => write!(f, "Region proxy {proxy:?} already registered"),
      | Self::RegionNotRegistered(region) => write!(f, "Region {region:?} not registered"),
      | Self::RegionProxyNotRegistered(proxy) => write!(f, "Region proxy {proxy:?} not registered"),
      | Self::ShardAlreadyAllocated(shard) => write!(f, "Shard [{shard:?}] already allocated"),
      | Self::ShardNotAllocated(shard) => write!(f, "Shard [{shard:?}] not allocated"),
    }
  }
}

impl<R: Debug, S: Debug> Error for CoordinatorStateError<R, S> {}
