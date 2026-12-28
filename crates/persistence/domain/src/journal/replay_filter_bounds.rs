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

//! Positive sliding-window and writer-history limits for a replay filter (`ReplayFilter.scala:40-41`).

use super::ReplayFilterConfigError;

/// Validated positive bounds for a replay filter (`ReplayFilter.scala:40-41`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayFilterBounds {
  window_size: u64,
  max_old_writers: u64,
}

impl ReplayFilterBounds {
  /// Default limits from Pekko's `persistence/src/main/resources/reference.conf:252-253`.
  pub const DEFAULT: Self = Self { window_size: 100, max_old_writers: 10 };

  /// Validates that `window_size` and `max_old_writers` are both strictly positive
  /// (`ReplayFilter.scala:40-41`).
  ///
  /// # Errors
  ///
  /// Returns [`ReplayFilterConfigError::ZeroWindowSize`] when `window_size == 0`, or
  /// [`ReplayFilterConfigError::ZeroMaxOldWriters`] when `max_old_writers == 0`.
  pub const fn new(window_size: u64, max_old_writers: u64) -> Result<Self, ReplayFilterConfigError> {
    if window_size == 0 {
      return Err(ReplayFilterConfigError::ZeroWindowSize);
    }
    if max_old_writers == 0 {
      return Err(ReplayFilterConfigError::ZeroMaxOldWriters);
    }
    Ok(Self { window_size, max_old_writers })
  }

  /// Returns the validated positive sliding-window size.
  #[must_use]
  pub const fn window_size(self) -> u64 {
    self.window_size
  }

  /// Returns the validated positive old-writer history bound.
  #[must_use]
  pub const fn max_old_writers(self) -> u64 {
    self.max_old_writers
  }
}
