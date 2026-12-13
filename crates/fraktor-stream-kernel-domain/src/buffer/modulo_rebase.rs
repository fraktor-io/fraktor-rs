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

//! Pure modulo wrap-around index rebase (`Buffers.scala:129-143`).

/// Rebased `(read_idx, write_idx)` pair for `ModuloFixedSizeBuffer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModuloRebase {
  /// Rebased read cursor index.
  pub read_idx: u64,
  /// Rebased write cursor index.
  pub write_idx: u64,
}

impl ModuloRebase {
  /// Computes the largest multiple of `capacity` not exceeding `threshold`
  /// (`Buffers.scala:137`: `Int.MaxValue - (Int.MaxValue % capacity)`).
  #[must_use]
  pub const fn compute_shift(threshold: u64, capacity: u64) -> Option<u64> {
    if capacity == 0 {
      return None;
    }
    Some(threshold - (threshold % capacity))
  }

  /// Subtracts `shift` from both `read_idx` and `write_idx`, preserving
  /// `used = write_idx - read_idx` and residues modulo `capacity`.
  #[must_use]
  pub const fn rebase_indices(read_idx: u64, write_idx: u64, shift: u64) -> Option<Self> {
    if read_idx < shift || write_idx < read_idx {
      return None;
    }
    Some(Self { read_idx: read_idx - shift, write_idx: write_idx - shift })
  }
}
