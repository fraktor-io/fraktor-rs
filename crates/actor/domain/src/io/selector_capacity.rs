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

//! The places that a selection handler has for its workers.

use super::CapacityVerdict;

#[cfg(test)]
#[path = "selector_capacity_test.rs"]
mod tests;

/// The places that a selection handler has for its workers.
///
/// Mirrors `childCount` and `MaxChannelsPerSelector` of `SelectionHandler`. Without a limit, no worker is
/// counted, because then nobody asks for the count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SelectorCapacity {
  limit: Option<u32>,
  taken: u32,
}

impl SelectorCapacity {
  /// Places for `limit` workers, or for any number of them.
  #[must_use]
  pub const fn new(limit: Option<u32>) -> Self {
    Self { limit, taken: 0 }
  }

  /// Decides about a command that has `retries_left`, and takes a place when a worker starts.
  pub const fn admit(&mut self, retries_left: u32) -> CapacityVerdict {
    let Some(limit) = self.limit else {
      return CapacityVerdict::Start;
    };
    if self.taken < limit {
      self.taken += 1;
      CapacityVerdict::Start
    } else if retries_left > 0 {
      CapacityVerdict::Retry(retries_left - 1)
    } else {
      CapacityVerdict::Refuse
    }
  }

  /// Gives the place of a worker back.
  pub const fn release(&mut self) {
    self.taken = self.taken.saturating_sub(1);
  }

  /// Whether the workers are counted, so that the end of each must be [released](Self::release).
  #[must_use]
  pub const fn is_limited(&self) -> bool {
    self.limit.is_some()
  }

  /// How many places are taken. 0 without a limit.
  #[must_use]
  pub const fn taken(&self) -> u32 {
    self.taken
  }
}
