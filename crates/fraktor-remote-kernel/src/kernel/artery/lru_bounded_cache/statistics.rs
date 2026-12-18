// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Snapshot statistics for [`super::LruBoundedCache`] (`LruBoundedCache.scala:22`).

/// Probe-distance and occupancy statistics of an [`super::LruBoundedCache`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CacheStatistics {
  entries: usize,
  max_probe_distance: usize,
  average_probe_distance: f64,
}

impl CacheStatistics {
  /// Constructs a statistics snapshot.
  #[must_use]
  pub const fn new(entries: usize, max_probe_distance: usize, average_probe_distance: f64) -> Self {
    Self { entries, max_probe_distance, average_probe_distance }
  }

  /// Number of occupied entries in the cache.
  #[must_use]
  pub const fn entries(&self) -> usize {
    self.entries
  }

  /// Maximum Robin-Hood probe distance across occupied entries.
  #[must_use]
  pub const fn max_probe_distance(&self) -> usize {
    self.max_probe_distance
  }

  /// Mean Robin-Hood probe distance across occupied entries.
  #[must_use]
  pub const fn average_probe_distance(&self) -> f64 {
    self.average_probe_distance
  }
}
