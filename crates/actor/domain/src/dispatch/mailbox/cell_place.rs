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

//! Pure decision of where the cell of an actor is once its mailbox closes.

#[cfg(test)]
#[path = "cell_place_test.rs"]
mod tests;

/// Where the cell of an actor is, as the slot of its mailbox tells it.
///
/// Pekko keeps an `ActorCell` in one place, and only the actor's own run closes
/// the mailbox (`dungeon/FaultHandling.scala:261`). Here a run takes the cell out
/// of the mailbox, and a forced end of the system can close the mailbox meanwhile.
/// `crates/actor/kernel/specs/impl/actor_liveness_impl.qnt` models what the place
/// says about the life of the actor (`isLive`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum CellPlace {
  /// In its mailbox. No run has it.
  Parked,
  /// In its mailbox, for a short look that runs no code of the actor.
  Borrowed,
  /// In a run, or not there yet.
  Out,
  /// In a run whose mailbox somebody else has closed. The run goes on to its end.
  CutOff,
  /// Gone for good, also when a run still has it: the end has been told. No run gets
  /// it any more.
  Ended,
}

impl CellPlace {
  /// Returns the place after the mailbox has closed for an end that is told: by the
  /// actor's own run (`dungeon/FaultHandling.scala:261`), or by whoever gives up its
  /// start. The actor has ended then, although a run may have it, as `isTerminated`
  /// answers of every closed mailbox (`dungeon/Dispatch.scala:71`).
  #[must_use]
  pub const fn close(self) -> Self {
    match self {
      | Self::Parked | Self::Borrowed | Self::Out | Self::CutOff | Self::Ended => Self::Ended,
    }
  }

  /// Returns the place after a forced end has closed the mailbox and told nobody. A run
  /// that has the cell keeps it.
  #[must_use]
  pub const fn cut_off(self) -> Self {
    match self {
      | Self::Out | Self::CutOff => Self::CutOff,
      | Self::Parked | Self::Borrowed | Self::Ended => Self::Ended,
    }
  }

  /// Returns the place after the run that has the cell is done with it, once the
  /// mailbox has closed. A cell that no run has stays where it is.
  #[must_use]
  pub const fn end_run(self) -> Self {
    match self {
      | Self::Out | Self::CutOff | Self::Ended => Self::Ended,
      | Self::Parked => Self::Parked,
      | Self::Borrowed => Self::Borrowed,
    }
  }

  /// Returns whether the actor has ended (`isTerminated`,
  /// `dungeon/Dispatch.scala:71`). It never becomes `false` again, as a closed
  /// mailbox stays closed (`Mailbox.scala:199-210`).
  #[must_use]
  pub const fn has_ended(self) -> bool {
    matches!(self, Self::Ended)
  }
}
