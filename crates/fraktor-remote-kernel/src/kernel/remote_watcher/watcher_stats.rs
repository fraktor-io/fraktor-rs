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

//! Snapshot of active remote watch bindings (`RemoteWatcher.scala:65-80`).

/// Active watch counts reported by [`super::RemoteWatcher::stats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatcherStats {
  watching: usize,
  watching_nodes: usize,
}

impl WatcherStats {
  /// Empty watch statistics (`RemoteWatcher.Stats.empty`).
  pub const EMPTY: Self = Self { watching: 0, watching_nodes: 0 };

  /// Creates statistics with explicit `(watching, watching_nodes)` counts.
  #[must_use]
  pub const fn counts(watching: usize, watching_nodes: usize) -> Self {
    Self { watching, watching_nodes }
  }

  /// Total number of `(watchee, watcher)` pairs currently monitored.
  #[must_use]
  pub const fn watching(&self) -> usize {
    self.watching
  }

  /// Number of distinct remote node addresses currently monitored.
  #[must_use]
  pub const fn watching_nodes(&self) -> usize {
    self.watching_nodes
  }
}
