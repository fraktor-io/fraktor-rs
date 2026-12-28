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

//! How the slices are split into ranges of the same size (`Persistence.scala:478-486`).

use super::NUMBER_OF_SLICES;

/// A number of ranges that divides the slices without a remainder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SliceRanges {
  number_of_ranges: usize,
  range_size: usize,
}

impl SliceRanges {
  /// Returns `None` unless `number_of_ranges` is a whole number divisor of the number of slices
  /// (`Persistence.scala:479-482`).
  #[must_use]
  pub const fn new(number_of_ranges: usize) -> Option<Self> {
    if number_of_ranges == 0 || !NUMBER_OF_SLICES.is_multiple_of(number_of_ranges) {
      return None;
    }
    Some(Self { number_of_ranges, range_size: NUMBER_OF_SLICES / number_of_ranges })
  }

  /// Returns the first and the last slice of the range `index`, or `None` when there is no such
  /// range (`Persistence.scala:483-485`).
  #[must_use]
  pub const fn bounds(self, index: usize) -> Option<(usize, usize)> {
    if index >= self.number_of_ranges {
      return None;
    }
    let first = index * self.range_size;
    Some((first, first + (self.range_size - 1)))
  }
}
