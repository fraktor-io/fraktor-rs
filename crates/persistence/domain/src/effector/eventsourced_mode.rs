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

//! Pure lifecycle state and decision rules for classic `Eventsourced` persistent actors
//! (`Eventsourced.scala:38-51,222-235,536-544,572-575,834-993`).

use super::CommandDecision;
use crate::event_sourcing::PersistRefusal;

/// Execution mode of a classic `Eventsourced` persistent actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventsourcedMode {
  /// Waiting for `RecoveryPermitGranted` from `/system/recoveryPermitter`.
  WaitingRecoveryPermit,
  /// Waiting for `LoadSnapshotResult` / `LoadSnapshotFailed` from the snapshot store.
  RecoveryStarted,
  /// Replaying journal events until `RecoverySuccess` or failure.
  Recovering,
  /// Processing user commands and async persist/defer callbacks.
  ProcessingCommands,
  /// Stashing incoming commands until all stashing `persist`/`defer` handlers complete.
  PersistingEvents,
  /// Stopped after recovery failure, write failure, or explicit stop.
  Stopped,
}

impl EventsourcedMode {
  /// Returns `true` while recovery is still running (`Eventsourced.scala:572-575`).
  #[must_use]
  pub const fn recovery_running(self) -> bool {
    matches!(self, Self::WaitingRecoveryPermit | Self::RecoveryStarted | Self::Recovering)
  }

  /// Returns `true` when `persist`, `persistAsync`, `defer`, or `deferAsync` may be called
  /// (`Eventsourced.scala:405,425,455,473,496,512`).
  #[must_use]
  pub const fn can_persist(self) -> bool {
    matches!(self, Self::ProcessingCommands | Self::PersistingEvents)
  }

  /// Returns the sequence number of the last one of `count` events that follow `sequence_nr`
  /// (`Eventsourced.scala:357-360,404-414,424-438`).
  ///
  /// No events leave `sequence_nr` as it is.
  ///
  /// # Errors
  ///
  /// Returns [`PersistRefusal::DuringReplay`] unless the actor may persist, whatever the number of
  /// events, and [`PersistRefusal::SequenceNrOverflow`] if an event gets no number.
  pub const fn last_sequence_nr_of(self, sequence_nr: u64, count: usize) -> Result<u64, PersistRefusal> {
    if !self.can_persist() {
      return Err(PersistRefusal::DuringReplay);
    }
    match sequence_nr.checked_add(count as u64) {
      | Some(last) => Ok(last),
      | None => Err(PersistRefusal::SequenceNrOverflow),
    }
  }

  /// Selects the processing mode from the number of pending stashing persist/defer invocations
  /// (`Eventsourced.scala:837-841,954-959,989-992`).
  #[must_use]
  pub const fn next_processing_mode(pending_stashing: u64) -> Self {
    if pending_stashing > 0 {
      Self::PersistingEvents
    } else {
      Self::ProcessingCommands
    }
  }

  /// Decrements the pending stashing invocation count when one stashing handler finishes
  /// (`Eventsourced.scala:979-987`).
  #[must_use]
  pub const fn on_stashing_complete(pending_stashing: u64) -> u64 {
    pending_stashing.saturating_sub(1)
  }

  /// Validates `deleteMessages(toSequenceNr)` against `lastSequenceNr`
  /// (`Eventsourced.scala:536-544`).
  ///
  /// `u64::MAX` deletes all messages regardless of `last_sequence_nr`.
  #[must_use]
  pub const fn delete_messages_allowed(to_sequence_nr: u64, last_sequence_nr: u64) -> bool {
    to_sequence_nr == u64::MAX || to_sequence_nr <= last_sequence_nr
  }

  /// Decides whether an incoming command fits into the internal stash of optional `capacity`
  /// (`Eventsourced.scala:222-235`).
  #[must_use]
  pub const fn internal_stash_decision(stashed: u64, capacity: Option<u64>) -> CommandDecision {
    match capacity {
      | None => CommandDecision::Stash,
      | Some(cap) => {
        if stashed < cap {
          CommandDecision::Stash
        } else {
          CommandDecision::Overflow
        }
      },
    }
  }
}
