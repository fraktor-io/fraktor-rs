// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Execution mode of a persistence effector (#886): the same command handling code runs
//! against a durable journal, an in-process store, or no store at all.

#[cfg(test)]
#[path = "persistence_mode_test.rs"]
mod tests;

/// Where a persistence effector writes its events and state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistenceMode {
  /// Writes to the configured journal plugin; recovery survives a process restart.
  Persisted,
  /// Writes to a store inside the process; recovery works until the process exits.
  Ephemeral,
  /// Writes nothing; every write completes at once and recovery finds nothing.
  Deferred,
}

impl PersistenceMode {
  /// Returns `true` when a write is appended to the journal plugin.
  #[must_use]
  pub const fn writes_journal(self) -> bool {
    matches!(self, Self::Persisted)
  }

  /// Returns `true` when written events stay available for recovery, so a write must
  /// complete before the next command is handled.
  #[must_use]
  pub const fn retains_writes(self) -> bool {
    matches!(self, Self::Persisted | Self::Ephemeral)
  }
}
