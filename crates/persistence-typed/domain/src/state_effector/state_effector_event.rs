// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What moves a state-sourced aggregate from one phase to the next.

use crate::StateRevision;

/// An input of [`StateEffectorMachine::step`](super::StateEffectorMachine::step).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateEffectorEvent {
  /// The recovery permitter granted a permit.
  PermitGranted,
  /// The store returned the state at `revision`, or none.
  GetSucceeded {
    /// Revision in the store, zero when nothing was ever stored.
    revision: StateRevision,
  },
  /// The store could not return the state.
  GetFailed,
  /// The store did not answer in time.
  RecoveryTimedOut,
  /// The aggregate asks to store a new state.
  BeginPersist,
  /// The aggregate asks to delete the state.
  BeginDelete,
  /// The store confirmed the write.
  WriteSucceeded,
  /// The store could not write.
  WriteFailed,
  /// The store holds another revision than the write expects.
  RevisionConflict,
  /// The actor got a poison pill.
  PoisonPill {
    /// Whether no stashed command waits.
    idle: bool,
  },
  /// No stashed command waits any more.
  StashDrained,
  /// The actor stops, or restarts with another machine.
  Ended,
}
