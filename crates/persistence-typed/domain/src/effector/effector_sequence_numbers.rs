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

//! The two sequence numbers of an incarnation, and when each of them moves.

use super::EffectorLifecycle;

#[cfg(test)]
#[path = "effector_sequence_numbers_test.rs"]
mod tests;

/// The sequence number of the state (`state.seqNr`) and the one that the handlers read
/// (`_currentSequenceNumber`, `Running.scala:255-262`).
///
/// They differ while a write applies its events, and after an event handler fails until the next
/// command (`Running.scala:541-589`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectorSequenceNumbers {
  state: u64,
  current: Option<u64>,
}

impl EffectorSequenceNumbers {
  /// Returns the numbers before the replay of the events. The handlers can read none, because the state
  /// is no `WithSeqNrAccessible` (`EventSourcedBehavior.scala:116-128`).
  #[must_use]
  pub const fn initial() -> Self {
    Self { state: 0, current: None }
  }

  /// Returns the numbers of a state at `sequence_nr`, which the handlers read as well
  /// (`ReplayingEvents.scala:146,336-337`).
  #[must_use]
  pub const fn at(sequence_nr: u64) -> Self {
    Self { state: sequence_nr, current: Some(sequence_nr) }
  }

  /// Follows the replay of the stored event `sequence_nr`, of which the event adapter made `adapted_events`
  /// events, or `None` when it failed (`ReplayingEvents.scala:138-199`).
  ///
  /// Only an event that is applied moves the numbers (`ReplayingEvents.scala:146,188-192`), so an event that
  /// the adapter drops keeps them. A failure moves them too, before the signal handler runs
  /// (`ReplayingEvents.scala:195-198`).
  #[must_use]
  pub const fn replayed(self, sequence_nr: u64, adapted_events: Option<usize>) -> Self {
    match adapted_events {
      | Some(0) => self,
      | _ => Self::at(sequence_nr),
    }
  }

  /// Moves only the number that the handlers read, as before the handler of each event of a write
  /// (`Running.scala:544,617`). No failure takes it back.
  #[must_use]
  pub const fn with_current(self, sequence_nr: u64) -> Self {
    Self { state: self.state, current: Some(sequence_nr) }
  }

  /// Raises the number of the state to an event that the journal has confirmed
  /// (`Running.scala:128-129,798`).
  #[must_use]
  pub const fn confirmed(self, sequence_nr: u64) -> Self {
    if sequence_nr > self.state {
      Self { state: sequence_nr, current: self.current }
    } else {
      self
    }
  }

  /// Ends the replay at the higher one of the last replayed event and the journal
  /// (`ReplayingEvents.scala:204-208`).
  #[must_use]
  pub const fn recovered(self, highest_journal_sequence_nr: u64) -> Self {
    if highest_journal_sequence_nr > self.state {
      Self::at(highest_journal_sequence_nr)
    } else {
      Self::at(self.state)
    }
  }

  /// Gives the handlers the number of the state again when `phase` handles commands, as a new
  /// `HandlingCommands` does (`Running.scala:262,290,1010`). An open write or snapshot keeps the number
  /// (`Running.scala:740,905`), and so does every other phase.
  #[must_use]
  pub const fn settled(self, phase: EffectorLifecycle) -> Self {
    match phase {
      | EffectorLifecycle::HandlingCommands => Self::at(self.state),
      | _ => self,
    }
  }

  /// Returns the number of the state, from which a write and a snapshot take theirs.
  #[must_use]
  pub const fn state(self) -> u64 {
    self.state
  }

  /// Returns the number that the handlers read, or `None` before the replay of the events.
  #[must_use]
  pub const fn current(self) -> Option<u64> {
    self.current
  }
}
