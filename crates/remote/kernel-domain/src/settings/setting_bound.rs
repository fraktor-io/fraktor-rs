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

//! One `requiring` of `ArterySettings.scala`.

/// The values that a setting may have. A duration counts in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingBound {
  /// Greater than the given value.
  MoreThan(u128),
  /// The given value or greater.
  AtLeast(u128),
  /// Less than the given value.
  LessThan(u128),
  /// From the first value to the second, both included.
  Within(u128, u128),
}

impl SettingBound {
  /// Whether the setting may have `value`.
  #[must_use]
  pub const fn admits(self, value: u128) -> bool {
    match self {
      | Self::MoreThan(limit) => value > limit,
      | Self::AtLeast(least) => value >= least,
      | Self::LessThan(limit) => value < limit,
      | Self::Within(least, most) => least <= value && value <= most,
    }
  }
}
