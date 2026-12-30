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

//! How many connections a listener accepts in one turn.

use super::AcceptStep;

#[cfg(test)]
#[path = "accept_batch_test.rs"]
mod tests;

/// How many connections a listener in push mode accepts in one turn.
///
/// Mirrors `acceptLimit` and `acceptAllPending` of `TcpListener`. A turn begins when a connection is there,
/// and the next one begins with the full `batch-accept-limit` again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcceptBatch {
  limit: u32,
  left: u32,
}

impl AcceptBatch {
  /// Turns of up to `limit` connections, and of one connection when `limit` is 0.
  #[must_use]
  pub const fn new(limit: u32) -> Self {
    Self { limit, left: limit }
  }

  /// Counts a connection that was accepted.
  pub const fn accepted(&mut self) -> AcceptStep {
    if self.left > 1 {
      self.left -= 1;
      AcceptStep::Try
    } else {
      self.left = self.limit;
      AcceptStep::Wait
    }
  }

  /// Ends the turn, because no further connection is there or the accept failed.
  pub const fn end_turn(&mut self) {
    self.left = self.limit;
  }
}
