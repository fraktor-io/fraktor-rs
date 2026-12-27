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

//! Validated input buffer size pair (`ActorMaterializer.scala:259-265`).

use super::InputBufferError;

/// Validated `(initial, max)` input buffer sizes for an island boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputBufferConfig {
  initial: u32,
  max: u32,
}

impl InputBufferConfig {
  /// Validates `initial` and `max` per `ActorMaterializer.scala:259-265`.
  ///
  /// # Errors
  ///
  /// Returns the first of these that applies:
  ///
  /// - [`InputBufferError::InitialMustBePositive`] when `initial` is zero.
  /// - [`InputBufferError::MaxMustBePowerOfTwo`] when `max` is zero or not a power of two.
  /// - [`InputBufferError::InitialExceedsMax`] when `initial` is greater than `max`.
  pub fn validate(initial: u32, max: u32) -> Result<Self, InputBufferError> {
    if initial == 0 {
      return Err(InputBufferError::InitialMustBePositive);
    }
    if max == 0 || (max & (max - 1)) != 0 {
      return Err(InputBufferError::MaxMustBePowerOfTwo);
    }
    if initial > max {
      return Err(InputBufferError::InitialExceedsMax);
    }
    Ok(Self { initial, max })
  }

  /// Returns the validated initial buffer size.
  #[must_use]
  pub const fn initial(self) -> u32 {
    self.initial
  }

  /// Returns the validated maximum buffer size (guaranteed power of two).
  #[must_use]
  pub const fn max(self) -> u32 {
    self.max
  }

  /// Computes `requestBatchSize = max(1, size / 2)` (`ActorGraphInterpreter.scala:174`).
  #[must_use]
  pub const fn request_batch_size(size: u32) -> u32 {
    let half = size / 2;
    if half == 0 {
      1
    } else {
      half
    }
  }
}
