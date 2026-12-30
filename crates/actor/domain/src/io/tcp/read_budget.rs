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

//! How many bytes a connection reads in one turn.

use super::ReadStep;

#[cfg(test)]
#[path = "read_budget_test.rs"]
mod tests;

/// How many bytes a connection reads in one turn. In pull mode, a turn has one part.
///
/// Mirrors `innerRead` of `TcpConnection`, with `direct-buffer-size` and `max-received-message-size`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadBudget {
  is_pull: bool,
  buffer: u32,
  left: u32,
}

impl ReadBudget {
  /// A turn of up to `limit` bytes, which are read in parts of up to `buffer` bytes.
  #[must_use]
  pub const fn new(is_pull: bool, buffer: u32, limit: u32) -> Self {
    Self { is_pull, buffer, left: limit }
  }

  /// The size of the next part, or `None` when the turn has used its limit.
  #[must_use]
  pub const fn space(&self) -> Option<u32> {
    if self.left == 0 {
      None
    } else if self.buffer < self.left {
      Some(self.buffer)
    } else {
      Some(self.left)
    }
  }

  /// Counts a part of `bytes` bytes, which are 0 when nothing was there.
  pub const fn read(&mut self, bytes: u32) -> ReadStep {
    match self.space() {
      | Some(space) if bytes == space => {
        self.left -= space;
        if self.is_pull {
          ReadStep::Stop
        } else {
          ReadStep::Again
        }
      },
      | _ if self.is_pull && bytes > 0 => ReadStep::Stop,
      | _ => ReadStep::Wait,
    }
  }
}
