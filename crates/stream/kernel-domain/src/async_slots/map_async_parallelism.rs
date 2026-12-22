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

//! The validated parallelism of a `mapAsync` stage (`Ops.scala:1358`, `Ops.scala:1505`).

use super::MapAsyncParallelismError;

/// The number of elements a `mapAsync` stage may hold at once; at least one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapAsyncParallelism {
  value: u32,
}

impl MapAsyncParallelism {
  /// Validates `parallelism` (`require(parallelism >= 1, "parallelism must be at least 1")`).
  ///
  /// # Errors
  ///
  /// Returns [`MapAsyncParallelismError::MustBeAtLeastOne`] when `parallelism < 1`.
  pub const fn validate(parallelism: i32) -> Result<Self, MapAsyncParallelismError> {
    if parallelism >= 1 {
      Ok(Self { value: parallelism as u32 })
    } else {
      Err(MapAsyncParallelismError::MustBeAtLeastOne)
    }
  }

  /// Returns the parallelism.
  #[must_use]
  pub const fn get(self) -> u32 {
    self.value
  }
}
