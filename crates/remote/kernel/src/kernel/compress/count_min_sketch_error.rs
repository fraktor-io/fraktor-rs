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

//! Errors returned by [`super::CountMinSketch`].

use core::error::Error;
use core::fmt::{Display, Formatter, Result as FmtResult};

/// Errors produced when constructing or updating a [`super::CountMinSketch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CountMinSketchError {
  /// Depth must be positive and width must be a positive power of two.
  InvalidDimensions {
    /// Requested row count.
    depth: u32,
    /// Requested bucket width per row.
    width: u32,
  },
  /// Negative increments are not supported.
  NegativeIncrement {
    /// Rejected increment value.
    count: i64,
  },
}

impl Display for CountMinSketchError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::InvalidDimensions { depth, width } => write!(f, "invalid CountMinSketch dimensions: {depth}x{width}"),
      | Self::NegativeIncrement { count } => write!(f, "negative increments not implemented: {count}"),
    }
  }
}

impl Error for CountMinSketchError {}
