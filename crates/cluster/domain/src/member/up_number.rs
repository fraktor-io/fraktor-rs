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
/// Every 32-bit integer is a number, also a negative one, because upstream checks nothing
/// (`Member.scala:103-105`). A member that is not up yet has no number, and compares like one with
/// [`UpNumber::MAX`]: upstream gives it `Int.MaxValue` (`Member.scala:121`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UpNumber(i32);

impl UpNumber {
  /// The highest number. The age does not tell a member with it from one that is not up.
  pub const MAX: Self = Self(i32::MAX);

  /// Creates a number.
  pub const fn new(value: i32) -> Self {
    Self(value)
  }

  /// The number as an integer.
  pub const fn get(self) -> i32 {
    self.0
  }

  /// Compares the numbers of two members: `Less` is the one that came up earlier. A member that is not up
  /// yet counts as [`UpNumber::MAX`] (`Member.scala:88-91`, `:121`).
  pub(super) const fn compare_rise(this: Option<Self>, other: Option<Self>) -> Ordering {
    let (this, other) = (Self::or_max(this), Self::or_max(other));
    if this.0 < other.0 {
      Ordering::Less
    } else if this.0 == other.0 {
      Ordering::Equal
    } else {
      Ordering::Greater
    }
  }

  const fn or_max(number: Option<Self>) -> Self {
    match number {
      | Some(number) => number,
      | None => Self::MAX,
    }
  }
}
