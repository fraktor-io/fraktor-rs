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

//! The wait of a channel for one interest.

#[cfg(test)]
#[path = "interest_wait_test.rs"]
mod tests;

/// The wait of a channel for one interest.
///
/// Each time the interest is enabled, the wait has the number of a new request to the host. The host ends
/// a request with one readiness at most. So each request is told once at most, also when the host saw the
/// readiness before the interest was disabled and reports it later, as a selector thread of Pekko that has
/// already sent `ChannelReadable`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InterestWait {
  enabled: bool,
  latest: u64,
  told: u64,
}

impl InterestWait {
  /// A wait that was never enabled.
  pub const IDLE: Self = Self { enabled: false, latest: 0, told: 0 };

  /// Whether the next readiness is told.
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    self.enabled
  }

  /// Enables the interest with the request `op`.
  pub const fn enable(&mut self, op: u64) {
    self.enabled = true;
    self.latest = op;
  }

  /// Disables the interest, and answers whether it was enabled.
  pub const fn disable(&mut self) -> bool {
    let was_enabled = self.enabled;
    self.enabled = false;
    was_enabled
  }

  /// Takes the readiness that ends the request `op`, and answers whether it is told.
  ///
  /// It is not when it was told before, and when the request is unknown.
  pub const fn ready(&mut self, op: u64) -> bool {
    if op <= self.told || op > self.latest {
      return false;
    }
    self.told = op;
    if op == self.latest {
      self.enabled = false;
    }
    true
  }
}
