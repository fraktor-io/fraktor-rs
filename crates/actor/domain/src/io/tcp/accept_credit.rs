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

//! How many connections a listener still accepts.

use super::accept_turn::AcceptTurn;
use super::AcceptStep;

#[cfg(test)]
#[path = "accept_credit_test.rs"]
mod tests;

/// How many connections a listener still accepts, and what it does next.
///
/// Mirrors `acceptLimit` and `acceptAllPending` of `TcpListener`. In push mode, each turn has the full
/// `batch-accept-limit`. In pull mode, there is only what `ResumeAccepting` said last.
///
/// Pekko accepts within the turn, and here the host accepts in between. So a connection can arrive after its
/// credit was taken away. It waits here then, as it waits in the backlog of the socket in Pekko.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct AcceptCredit {
  batch: Option<u32>,
  left: u32,
  turn: AcceptTurn,
}

impl AcceptCredit {
  /// Turns of up to `limit` connections, and of one connection when `limit` is 0.
  #[must_use]
  pub const fn push(limit: u32) -> Self {
    Self { batch: Some(limit), left: limit, turn: AcceptTurn::Idle }
  }

  /// No connection, until somebody [asks](Self::resume) for some.
  #[must_use]
  pub const fn pull() -> Self {
    Self { batch: None, left: 0, turn: AcceptTurn::Idle }
  }

  /// Replaces what is left by `batch_size` connections, and by none when that is not positive.
  pub const fn resume(&mut self, batch_size: i32) {
    self.left = if batch_size > 0 { batch_size as u32 } else { 0 };
  }

  /// The host has accepted a connection.
  pub const fn arrived(&mut self) {
    self.turn = AcceptTurn::Arrived;
  }

  /// The request ended without a connection, and with it the turn.
  pub const fn ended(&mut self) {
    self.turn = AcceptTurn::Idle;
    if let Some(limit) = self.batch {
      self.left = limit;
    }
  }

  /// What the listener does next, or `None` when it waits for the host or for a credit.
  pub const fn advance(&mut self) -> Option<AcceptStep> {
    match self.turn {
      | AcceptTurn::Cancelling => None,
      | AcceptTurn::Asked => {
        if self.left == 0 && self.batch.is_none() {
          self.turn = AcceptTurn::Cancelling;
          Some(AcceptStep::Cancel)
        } else {
          None
        }
      },
      | AcceptTurn::Arrived => {
        if self.left == 0 && !self.refill() {
          return None;
        }
        self.left -= 1;
        self.turn = AcceptTurn::Taking;
        Some(AcceptStep::Take)
      },
      | AcceptTurn::Taking if self.left > 0 => {
        self.turn = AcceptTurn::Asked;
        Some(AcceptStep::Try)
      },
      | AcceptTurn::Idle | AcceptTurn::Taking => {
        self.turn = AcceptTurn::Idle;
        if self.left == 0 && !self.refill() {
          return None;
        }
        self.turn = AcceptTurn::Asked;
        Some(AcceptStep::Wait)
      },
    }
  }

  /// Begins a turn in push mode with at least one connection. `false` in pull mode.
  const fn refill(&mut self) -> bool {
    match self.batch {
      | Some(limit) => {
        self.left = if limit > 0 { limit } else { 1 };
        true
      },
      | None => false,
    }
  }
}
