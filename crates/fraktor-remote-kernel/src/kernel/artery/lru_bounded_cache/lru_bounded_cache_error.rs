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

//! Validation errors for [`super::LruBoundedCache`] construction (`LruBoundedCache.scala:38-40`).

use core::{error::Error, fmt};

/// Errors returned when constructing [`super::LruBoundedCache`] with invalid parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruBoundedCacheError {
  /// Capacity must be greater than zero.
  ZeroCapacity,
  /// Capacity must be a power of two.
  NonPowerOfTwoCapacity,
  /// Eviction age threshold must be less than or equal to capacity and fit in `i32`.
  InvalidAgeThreshold,
}

impl fmt::Display for LruBoundedCacheError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ZeroCapacity => f.write_str("capacity must be larger than zero"),
      | Self::NonPowerOfTwoCapacity => f.write_str("capacity must be a power of two"),
      | Self::InvalidAgeThreshold => f.write_str("eviction age threshold must be <= capacity"),
    }
  }
}

impl Error for LruBoundedCacheError {}
