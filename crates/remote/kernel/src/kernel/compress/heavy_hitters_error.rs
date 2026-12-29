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

//! Errors returned by [`super::HeavyHitters`].

use core::error::Error;
use core::fmt::{Display, Formatter, Result as FmtResult};

/// Errors produced when constructing [`super::HeavyHitters`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeavyHittersError {
  /// Maximum count must be `0` (disabled) or a power of two at most `2^30`.
  InvalidMax {
    /// Rejected maximum heavy-hitter capacity.
    max: u32,
  },
}

impl Display for HeavyHittersError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let Self::InvalidMax { max } = self;
    write!(f, "maximum number of heavy hitters must be 0 or 2^k, got {max}")
  }
}

impl Error for HeavyHittersError {}
