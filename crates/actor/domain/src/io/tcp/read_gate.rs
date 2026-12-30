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

//! Whether a connection reads.

use super::ReadBudget;

#[cfg(test)]
#[path = "read_gate_test.rs"]
mod tests;

/// Whether a connection reads. Mirrors `pullMode` and `readingSuspended` of `TcpConnection`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadGate {
  is_pull: bool,
  is_suspended: bool,
}

impl ReadGate {
  /// A connection in pull mode is suspended until somebody resumes it.
  #[must_use]
  pub const fn new(is_pull: bool) -> Self {
    Self { is_pull, is_suspended: is_pull }
  }

  /// The connection does not read any more.
  pub const fn suspend(&mut self) {
    self.is_suspended = true;
  }

  /// The connection reads again.
  pub const fn resume(&mut self) {
    self.is_suspended = false;
  }

  /// A handler registers. Answers whether the connection reads now, which push mode does in any case.
  pub const fn register(&mut self) -> bool {
    if !self.is_pull {
      self.is_suspended = false;
    }
    !self.is_suspended
  }

  /// Whether the connection reads.
  #[must_use]
  pub const fn is_open(&self) -> bool {
    !self.is_suspended
  }

  /// Whether a turn that used its limit is followed by another one that nobody asks for.
  #[must_use]
  pub const fn reads_on(&self) -> bool {
    !self.is_pull
  }

  /// A turn of up to `limit` bytes, which are read in parts of up to `buffer` bytes.
  #[must_use]
  pub const fn budget(&self, buffer: u32, limit: u32) -> ReadBudget {
    ReadBudget::new(self.is_pull, buffer, limit)
  }
}
