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

//! The settings of the filter that checks replayed events.

use crate::replay::ReplayFilterMode;

/// How a journal looks for events of overlapping writers in a replay
/// (`replay-filter` in `reference.conf`).
#[derive(Clone, Copy, Debug)]
pub struct ReplayFilterSettings {
  mode: ReplayFilterMode,
  window_size: usize,
  max_old_writers: usize,
  debug: bool,
}

impl ReplayFilterSettings {
  /// Creates the default settings: the filter discards the events of old
  /// writers, holds back 100 events, and remembers 10 old writers.
  #[must_use]
  pub const fn new() -> Self {
    Self { mode: ReplayFilterMode::RepairByDiscardOld, window_size: 100, max_old_writers: 10, debug: false }
  }

  /// Sets what happens to an invalid event (`mode`).
  #[must_use]
  pub const fn with_mode(mut self, mode: ReplayFilterMode) -> Self {
    self.mode = mode;
    self
  }

  /// Sets how many events the filter holds back at most to compare them with
  /// later ones (`window-size`). With 0, each replay restarts the journal.
  #[must_use]
  pub const fn with_window_size(mut self, window_size: usize) -> Self {
    self.window_size = window_size;
    self
  }

  /// Sets how many replaced writers the filter remembers (`max-old-writers`).
  /// With 0, each replay restarts the journal.
  #[must_use]
  pub const fn with_max_old_writers(mut self, max_old_writers: usize) -> Self {
    self.max_old_writers = max_old_writers;
    self
  }

  /// Sets whether the filter logs each event (`debug`).
  #[must_use]
  pub const fn with_debug(mut self, debug: bool) -> Self {
    self.debug = debug;
    self
  }

  /// Returns the replay filter mode (`mode`).
  #[must_use]
  pub const fn mode(self) -> ReplayFilterMode {
    self.mode
  }

  /// Returns the look-ahead window size (`window-size`).
  #[must_use]
  pub const fn window_size(self) -> usize {
    self.window_size
  }

  /// Returns the maximum number of old writers tracked (`max-old-writers`).
  #[must_use]
  pub const fn max_old_writers(self) -> usize {
    self.max_old_writers
  }

  /// Returns whether debug logging is enabled (`debug`).
  #[must_use]
  pub const fn debug(self) -> bool {
    self.debug
  }
}

impl Default for ReplayFilterSettings {
  fn default() -> Self {
    Self::new()
  }
}
