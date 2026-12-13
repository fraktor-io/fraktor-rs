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

//! The scan of a smallest-mailbox router over its routees.

#[cfg(test)]
#[path = "smallest_mailbox_scan_test.rs"]
mod tests;

use crate::routing::{RouteeMailboxLoad, SmallestMailboxChoice};

/// The best routee a smallest-mailbox scan has seen, carried from its first
/// pass into its second (`SmallestMailbox.scala:64-93`).
///
/// The router offers each routee in order, first without counting messages and
/// then counting them. A routee that scores 0 wins at once; otherwise the routee
/// that scored strictly lower than every one before it is the proposal.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SmallestMailboxScan {
  proposal: Option<usize>,
  score: i64,
}

impl SmallestMailboxScan {
  /// Creates a scan that has seen no routee.
  #[must_use]
  pub const fn new() -> Self {
    Self { proposal: None, score: i64::MAX }
  }

  /// Offers the routee at `index` with what the scan read of its mailbox, and
  /// returns whether it wins at once with score 0.
  pub const fn offer(&mut self, index: usize, load: RouteeMailboxLoad) -> bool {
    let score = load.score();
    if score < self.score {
      self.proposal = Some(index);
      self.score = score;
    }
    score == 0
  }

  /// Returns the index of the routee with the lowest score offered so far, the
  /// earliest among equals.
  #[must_use]
  pub const fn proposal(&self) -> Option<usize> {
    self.proposal
  }

  /// Returns where the router sends after the scan: the proposal, or a random
  /// routee when the proposal has stopped by now (`SmallestMailbox.scala:74`).
  ///
  /// A stopped routee scores 0 and wins at once, so a proposal is stopped only
  /// when it stopped after the scan read it.
  #[must_use]
  pub const fn settle(&self, proposal_terminated: bool) -> SmallestMailboxChoice {
    match self.proposal {
      | None => SmallestMailboxChoice::NoRoutee,
      | Some(_) if proposal_terminated => SmallestMailboxChoice::AnyRoutee,
      | Some(index) => SmallestMailboxChoice::Routee(index),
    }
  }
}

impl Default for SmallestMailboxScan {
  fn default() -> Self {
    Self::new()
  }
}
