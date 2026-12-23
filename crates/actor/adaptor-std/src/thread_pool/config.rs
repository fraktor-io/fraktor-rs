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

//! The size of a thread pool scaled by the number of processors.

use std::num;
use std::thread;

#[cfg(test)]
#[path = "config_test.rs"]
mod tests;

/// Returns the number of processors times `multiplier`, rounded up, kept
/// between `floor` and `ceiling`.
///
/// Mirrors `ThreadPoolConfig.scaledPoolSize` (`ThreadPoolBuilder.scala:51-52`),
/// which the `fork-join-executor`'s `parallelism-min`, `parallelism-factor`
/// and `parallelism-max` go through. The number of processors is
/// [`thread::available_parallelism`], or 1 when it cannot be read.
pub fn scaled_pool_size(floor: usize, multiplier: f64, ceiling: usize) -> usize {
  let processors = available_processors();
  scaled(processors, floor, multiplier, ceiling)
}

/// A float that does not fit saturates, as Scala's `toInt` does.
pub(super) fn scaled(processors: usize, floor: usize, multiplier: f64, ceiling: usize) -> usize {
  ((processors as f64 * multiplier).ceil() as usize).max(floor).min(ceiling)
}

/// The number of processors [`thread::available_parallelism`] reads, or 1 when
/// it cannot be read.
pub(super) fn available_processors() -> usize {
  thread::available_parallelism().map_or(1, num::NonZeroUsize::get)
}
