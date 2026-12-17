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

//! Optimistic revision of a durable state object (`DurableStateUpdateStore.scala:26-64`).

#[cfg(test)]
#[path = "durable_state_revision_test.rs"]
mod tests;

/// Revision of the state stored for one persistence id.
///
/// `DurableStateRevision::ZERO` stands for "nothing stored yet". A write must name the
/// revision one above the stored one; a write naming any other revision is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurableStateRevision {
  raw: u64,
}

impl DurableStateRevision {
  /// Revision before any state has been stored.
  pub const ZERO: Self = Self { raw: 0 };

  /// Constructs a revision from its raw value.
  #[must_use]
  pub const fn new(raw: u64) -> Self {
    Self { raw }
  }

  /// Returns the raw value.
  #[must_use]
  pub const fn value(self) -> u64 {
    self.raw
  }

  /// Returns the revision that the next write must name, or `None` when the value is `u64::MAX`.
  #[must_use]
  pub const fn next(self) -> Option<Self> {
    match self.raw.checked_add(1) {
      | Some(raw) => Some(Self { raw }),
      | None => None,
    }
  }

  /// Returns `true` when a write naming `proposed` may replace the state stored at `self`.
  #[must_use]
  pub const fn accepts(self, proposed: Self) -> bool {
    match self.raw.checked_add(1) {
      | Some(expected) => proposed.raw == expected,
      | None => false,
    }
  }
}
