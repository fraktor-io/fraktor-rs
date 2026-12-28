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

//! Monotonic sequence number for Artery system-message delivery (`SeqNo`).

/// Sequence number assigned to a system message within an association incarnation.
///
/// `SeqNo::ZERO` represents the initial state before any message is sent or received;
/// sent system messages are numbered starting from `SeqNo::FIRST` (`1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeqNo {
  raw: u64,
}

impl SeqNo {
  /// Sequence number of the first system message in an incarnation.
  pub const FIRST: Self = Self { raw: 1 };
  /// Sentinel sequence number before any system message has been sent or received.
  pub const ZERO: Self = Self { raw: 0 };

  /// Constructs a sequence number from its raw `u64` value.
  #[must_use]
  pub const fn new(raw: u64) -> Self {
    Self { raw }
  }

  /// Returns the underlying `u64` value.
  #[must_use]
  pub const fn raw(self) -> u64 {
    self.raw
  }

  /// Returns the strictly greater successor sequence number, or `None` on `u64::MAX`.
  #[must_use]
  pub const fn next(self) -> Option<Self> {
    match self.raw.checked_add(1) {
      | Some(next_raw) => Some(Self { raw: next_raw }),
      | None => None,
    }
  }

  /// Returns `true` when `self` is strictly greater than `other`.
  #[must_use]
  pub const fn is_after(self, other: Self) -> bool {
    self.raw > other.raw
  }

  /// Returns `true` when `self` is less than or equal to `other`.
  #[must_use]
  pub const fn is_at_most(self, other: Self) -> bool {
    self.raw <= other.raw
  }

  /// Returns the saturating distance `self - earlier`.
  #[must_use]
  pub const fn distance_from(self, earlier: Self) -> u64 {
    self.raw.saturating_sub(earlier.raw)
  }
}
