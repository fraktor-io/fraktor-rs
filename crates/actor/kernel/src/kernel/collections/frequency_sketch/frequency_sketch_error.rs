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
// Copyright 2015 Ben Manes. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The reason a frequency sketch refuses its settings.

use core::{error::Error, fmt};

/// Why the settings of a `FrequencySketch`, which is internal to this crate, or
/// of a [`FastFrequencySketch`](super::FastFrequencySketch) give no sketch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrequencySketchError {
  /// The computed number of counters per row does not fit in an `i32`
  /// (`FrequencySketch.scala:65,264`).
  WidthTooLarge {
    /// The computed width.
    width: i64,
  },
  /// The number of counters per row is not a power of two
  /// (`FrequencySketch.scala:137,288`).
  WidthNotPowerOfTwo {
    /// The computed width.
    width: i32,
  },
  /// The number of counters per row is not positive. Pekko accepts it and
  /// fails at the first update.
  WidthNotPositive {
    /// The computed width.
    width: i32,
  },
  /// The size of a counter is not 2, 4, 8, 16, 32 or 64 bits
  /// (`FrequencySketch.scala:138`).
  InvalidCounterBits {
    /// The refused size.
    counter_bits: i32,
  },
  /// The number of rows is negative, where Pekko's array allocation throws
  /// `NegativeArraySizeException`.
  NegativeDepth {
    /// The refused number of rows.
    depth: i32,
  },
}

impl fmt::Display for FrequencySketchError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::WidthTooLarge { width } => {
        write!(f, "computed width ({width}) exceeds i32::MAX; reduce the capacity or the width multiplier")
      },
      | Self::WidthNotPowerOfTwo { width } => write!(f, "width must be a power of two, got {width}"),
      | Self::WidthNotPositive { width } => write!(f, "width must be positive, got {width}"),
      | Self::InvalidCounterBits { counter_bits } => {
        write!(f, "counter bits must be 2, 4, 8, 16, 32 or 64, got {counter_bits}")
      },
      | Self::NegativeDepth { depth } => write!(f, "depth must not be negative, got {depth}"),
    }
  }
}

impl Error for FrequencySketchError {}
