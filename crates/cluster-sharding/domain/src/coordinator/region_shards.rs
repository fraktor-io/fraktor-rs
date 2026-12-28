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

use alloc::vec::Vec;

/// A registered region and its shards, in the order in which they were allocated.
#[derive(Clone, Debug)]
pub struct RegionShards<R, S> {
  pub(super) region: R,
  pub(super) shards: Vec<S>,
}

impl<R, S> RegionShards<R, S> {
  /// The region.
  pub const fn region(&self) -> &R {
    &self.region
  }

  /// The shards of the region.
  pub fn shards(&self) -> &[S] {
    &self.shards
  }
}
