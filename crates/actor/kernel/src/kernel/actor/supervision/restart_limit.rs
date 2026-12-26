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

//! The maximum number of restart requests a child may receive.

use fraktor_actor_kernel_domain::supervision::RetryLimit;

use core::fmt;

#[cfg(test)]
#[path = "restart_limit_test.rs"]
mod tests;

/// A restart allowance: a finite maximum, including zero to forbid every
/// restart, or an omitted maximum that allows every restart.
///
/// Mirrors Pekko's `maxNrOfRetriesOption`: a negative `maxNrOfRetries` is
/// omitted and every request is allowed, otherwise the value caps the requests.
/// The judgments on it live in the kernel's domain crate as
/// [`RetryLimit`], which this type carries.
#[derive(Clone, Copy)]
pub struct RestartLimit(RetryLimit);

impl RestartLimit {
  /// Creates a finite allowance. Every unsigned value is valid; zero denies
  /// the first request and positive values allow that many requests.
  pub fn new(maximum: u32) -> Self {
    Self(RetryLimit::new(maximum))
  }

  /// Omits the maximum. A strategy with no time window allows every restart.
  pub fn unlimited() -> Self {
    Self(RetryLimit::unlimited())
  }

  /// Returns the maximum, or `None` when this allowance omits one.
  pub(crate) fn maximum(self) -> Option<u32> {
    self.0.maximum()
  }

  /// Returns the allowance the domain's judgments read.
  pub(crate) fn retry_limit(self) -> RetryLimit {
    self.0
  }
}

impl fmt::Debug for RestartLimit {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.0.maximum() {
      | Some(maximum) => fmt::Debug::fmt(&maximum, formatter),
      | None => formatter.write_str("unlimited"),
    }
  }
}
