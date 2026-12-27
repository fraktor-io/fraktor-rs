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

use super::Version;

#[cfg(test)]
#[path = "version_counter_test.rs"]
mod tests;

/// Hands out the versions of a process, starting at 1 (`VersionVector.scala:90`).
///
/// Every version vector that a process writes to must take its versions from the same counter. The owner of
/// the counter shares it, because this crate has no global state.
#[derive(Debug)]
pub struct VersionCounter {
  next: i64,
}

impl VersionCounter {
  /// A counter that starts at version 1.
  #[must_use]
  pub const fn new() -> Self {
    Self { next: 1 }
  }

  /// The next version. After [`i64::MAX`] the versions go on at [`i64::MIN`], as those of an `AtomicLong` do.
  pub const fn take(&mut self) -> Version {
    let version = Version::new(self.next);
    self.next = self.next.wrapping_add(1);
    version
  }
}

impl Default for VersionCounter {
  fn default() -> Self {
    Self::new()
  }
}
