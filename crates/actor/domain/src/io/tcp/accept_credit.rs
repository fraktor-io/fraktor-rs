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
use super::turn_credit::TurnCredit;
use super::AcceptStep;

#[cfg(test)]
#[path = "accept_credit_test.rs"]
mod tests;

/// How many connections a listener still accepts, and what it does next.
///
/// Mirrors `acceptLimit` and `acceptAllPending` of `TcpListener`. In push mode, each turn has the full
/// `batch-accept-limit`, unless `ResumeAccepting` temporarily replaces it for the current accept turn. In
/// pull mode, there is only what `ResumeAccepting` said last.
///
/// Pekko accepts within the turn, and here the host accepts in between. So a connection can arrive after its
/// credit was taken away. It waits here then, as it waits in the backlog of the socket in Pekko.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct AcceptCredit {
  batch: Option<u32>,
  credit: TurnCredit,
  turn: AcceptTurn,
}

impl AcceptCredit {
  /// Turns of up to `limit` connections, and of one connection when `limit` is 0.
  #[must_use]
  pub const fn push(limit: u32) -> Self {
    Self { batch: Some(limit), credit: TurnCredit::Remaining(limit), turn: AcceptTurn::Idle }
  }

  /// No connection, until somebody [asks](Self::resume) for some.
  #[must_use]
  pub const fn pull() -> Self {
    Self { batch: None, credit: TurnCredit::Remaining(0), turn: AcceptTurn::Idle }
  }

  /// Replaces what is left by `batch_size` connections, and by none when that is not positive.
  pub const fn resume(&mut self, batch_size: i32) {
    if batch_size > 0 {
      self.credit = TurnCredit::Remaining(batch_size as u32);
    } else {
      self.credit = match self.batch {
        | Some(_) => TurnCredit::ReplacedZero,
        | None => TurnCredit::Remaining(0),
      };
    }
  }

  /// The host has accepted a connection.
  pub const fn arrived(&mut self) {
    self.turn = AcceptTurn::Arrived;
  }

  /// The request ended without a connection, and with it the turn.
  pub const fn ended(&mut self) {
    self.turn = AcceptTurn::Idle;
    if let Some(limit) = self.batch {
      self.credit = TurnCredit::Remaining(limit);
    }
  }

  /// What the listener does next, or `None` when it waits for the host or for a credit.
  pub const fn advance(&mut self) -> Option<AcceptStep> {
    match self.turn {
      | AcceptTurn::Cancelling => None,
      | AcceptTurn::Asked => self.advance_asked(),
      | AcceptTurn::Arrived => self.advance_arrived(),
      | AcceptTurn::Taking => self.advance_taking(),
      | AcceptTurn::Idle => self.advance_idle(),
    }
  }

  const fn advance_asked(&mut self) -> Option<AcceptStep> {
    match (self.batch, self.credit) {
      | (None, TurnCredit::Remaining(0) | TurnCredit::ReplacedZero) => {
        self.turn = AcceptTurn::Cancelling;
        Some(AcceptStep::Cancel)
      },
      | _ => None,
    }
  }

  const fn advance_arrived(&mut self) -> Option<AcceptStep> {
    match self.credit {
      | TurnCredit::Remaining(0) => match self.batch {
        | Some(limit) => {
          self.credit = TurnCredit::Remaining(Self::default_batch(limit) - 1);
          self.turn = AcceptTurn::Taking;
          Some(AcceptStep::Take)
        },
        | None => None,
      },
      | TurnCredit::Remaining(left) => {
        self.credit = TurnCredit::Remaining(left - 1);
        self.turn = AcceptTurn::Taking;
        Some(AcceptStep::Take)
      },
      | TurnCredit::ReplacedZero => match self.batch {
        | Some(limit) => {
          self.credit = TurnCredit::Remaining(Self::default_batch(limit));
          self.turn = AcceptTurn::Asked;
          Some(AcceptStep::Wait)
        },
        | None => None,
      },
    }
  }

  const fn advance_taking(&mut self) -> Option<AcceptStep> {
    match self.credit {
      | TurnCredit::Remaining(0) | TurnCredit::ReplacedZero => match self.batch {
        | Some(limit) => {
          self.credit = TurnCredit::Remaining(Self::default_batch(limit));
          self.turn = AcceptTurn::Asked;
          Some(AcceptStep::Wait)
        },
        | None => {
          self.turn = AcceptTurn::Idle;
          None
        },
      },
      | TurnCredit::Remaining(_) => {
        self.turn = AcceptTurn::Asked;
        Some(AcceptStep::Try)
      },
    }
  }

  const fn advance_idle(&mut self) -> Option<AcceptStep> {
    match self.credit {
      | TurnCredit::Remaining(0) => match self.batch {
        | Some(limit) => {
          self.credit = TurnCredit::Remaining(Self::default_batch(limit));
          self.turn = AcceptTurn::Asked;
          Some(AcceptStep::Wait)
        },
        | None => None,
      },
      | TurnCredit::ReplacedZero => match self.batch {
        | Some(_) => {
          self.turn = AcceptTurn::Asked;
          Some(AcceptStep::Wait)
        },
        | None => None,
      },
      | TurnCredit::Remaining(_) => {
        self.turn = AcceptTurn::Asked;
        Some(AcceptStep::Wait)
      },
    }
  }

  /// The default batch of a push-mode turn, which is at least one connection.
  const fn default_batch(limit: u32) -> u32 {
    if limit > 0 {
      limit
    } else {
      1
    }
  }
}
