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

//! Error returned when splitting persistence slices into invalid range counts
//! (`Persistence.scala:477-487`).

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

/// Error raised when `number_of_ranges` does not evenly divide `Persistence::NUMBER_OF_SLICES`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SliceRangeError {
  /// `number_of_ranges` was zero or not a divisor of `number_of_slices`.
  InvalidNumberOfRanges {
    /// Requested number of slice ranges.
    number_of_ranges: usize,
    /// Fixed total number of slices (`1024`).
    number_of_slices: usize,
  },
}

impl Display for SliceRangeError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::InvalidNumberOfRanges { number_of_ranges, number_of_slices } => write!(
        f,
        "numberOfRanges [{number_of_ranges}] must be a whole number divisor of numberOfSlices [{number_of_slices}]."
      ),
    }
  }
}

impl Error for SliceRangeError {}
