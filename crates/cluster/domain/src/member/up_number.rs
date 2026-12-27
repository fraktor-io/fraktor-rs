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

use core::cmp::Ordering;

/// The number that a member gets when the leader moves it to `Up`: members that came up earlier have
/// a lower one (`ClusterDaemon.scala:1487-1502`).
///
/// A member that is not up yet has no number. Upstream says so with `Int.MaxValue` (`Member.scala:121`),
/// so the highest number is one less. Every other 32-bit integer is a number, also a negative one, because
/// upstream checks nothing (`Member.scala:103-105`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UpNumber(i32);

impl UpNumber {
  /// The highest number.
  pub const MAX: Self = Self(i32::MAX - 1);

  /// Creates a number, or answers `None` above [`UpNumber::MAX`].
  pub const fn new(value: i32) -> Option<Self> {
    if value <= Self::MAX.0 {
      Some(Self(value))
    } else {
      None
    }
  }

  /// The number as an integer.
  pub const fn get(self) -> i32 {
    self.0
  }

  /// Compares the numbers of two members: `Less` is the one that came up earlier. A member that is not up
  /// yet comes after every member that is (`Member.scala:88-91`, `:121`).
  pub(super) const fn compare_rise(this: Option<Self>, other: Option<Self>) -> Ordering {
    match (this, other) {
      | (None, None) => Ordering::Equal,
      | (None, Some(_)) => Ordering::Greater,
      | (Some(_), None) => Ordering::Less,
      | (Some(this), Some(other)) => {
        if this.0 < other.0 {
          Ordering::Less
        } else if this.0 == other.0 {
          Ordering::Equal
        } else {
          Ordering::Greater
        }
      },
    }
  }
}
