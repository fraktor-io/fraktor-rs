// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What happens to a command that arrives.

/// The verdict of [`StateEffectorMachine::admit_command`](super::StateEffectorMachine::admit_command).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateCommandAdmit {
  /// The aggregate handles the command now.
  HandleNow,
  /// The command waits in the stash.
  Stash,
  /// The stash is full.
  Overflow,
  /// The actor is about to stop and takes no more commands.
  Unhandled,
  /// The actor has stopped.
  Stopped,
}
