// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What an effector does with an incoming command.

/// Outcome of an incoming command in the current effector phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandDecision {
  /// Runs the command handler now.
  Handle,
  /// Stashes the command until recovery or the in-flight write completes.
  Stash,
  /// Rejects the command because the stash is full (`StashManagement.scala:58-70`).
  Overflow,
  /// Discards the command because the effector is stopping (`Running.scala:759-762`).
  Discard,
}
