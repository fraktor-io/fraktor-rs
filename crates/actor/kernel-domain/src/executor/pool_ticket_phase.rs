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

//! Pure steps of one ticket that has the default pool settle the end of the
//! system (#2889).

/// Where one ticket for the default pool stands between the call that hands
/// it over and the run that drains the internal tasks and settles the system.
///
/// A call that leaves the end of the system behind needs a ticket that starts
/// after that. It may rely on the ticket of another call only when the pool
/// has accepted that one and it has not started yet. The pool can still refuse
/// a ticket it has only been offered, or run it on the thread that offers it,
/// and that call then does no more than its own part (#2889).
///
/// Mirrors `phase` in `crates/actor/kernel/specs/impl/settle_ticket_impl.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum PoolTicketPhase {
  /// The pool has the ticket, and its answer is still to come.
  Offered,
  /// A thread of the pool has started the ticket before the answer.
  StartedEarly,
  /// The ticket has gone without a settle before the answer.
  LeftEarly,
  /// The pool has accepted the ticket and not started it.
  Waiting,
  /// Nothing more comes of the ticket.
  Over,
}

impl PoolTicketPhase {
  /// Returns whether a call may leave its work to this ticket instead of
  /// handing over one of its own.
  #[must_use]
  pub const fn carries_settle(self) -> bool {
    matches!(self, Self::Waiting)
  }

  /// Returns whether the ticket does the work of the call that offered it,
  /// once the pool has `accepted` it or not. Otherwise that call does it.
  #[must_use]
  pub const fn serves_offerer(self, accepted: bool) -> bool {
    accepted && matches!(self, Self::Offered | Self::StartedEarly)
  }

  /// Returns whether a ticket that runs now leaves its work to the caller's
  /// drive: it runs `by_offerer`, inside the call that offers it, or
  /// `while_handing`, inside the loop of an executor without threads (#1229).
  #[must_use]
  pub const fn leaves_to_caller(self, by_offerer: bool, while_handing: bool) -> bool {
    while_handing || (by_offerer && matches!(self, Self::Offered))
  }

  /// The phase after the pool has answered.
  #[must_use]
  pub const fn answered(self, accepted: bool) -> Self {
    match self {
      | Self::Offered if accepted => Self::Waiting,
      | Self::Waiting => Self::Waiting,
      | Self::Offered | Self::StartedEarly | Self::LeftEarly | Self::Over => Self::Over,
    }
  }

  /// The phase after a thread of the pool has started the ticket.
  #[must_use]
  pub const fn started(self) -> Self {
    match self {
      | Self::Offered => Self::StartedEarly,
      | Self::StartedEarly | Self::LeftEarly => self,
      | Self::Waiting | Self::Over => Self::Over,
    }
  }

  /// The phase after the ticket has gone without a settle: dropped, or run
  /// where it leaves its work to the caller's drive.
  #[must_use]
  pub const fn left(self) -> Self {
    match self {
      | Self::Offered => Self::LeftEarly,
      | Self::StartedEarly | Self::LeftEarly => self,
      | Self::Waiting | Self::Over => Self::Over,
    }
  }
}
