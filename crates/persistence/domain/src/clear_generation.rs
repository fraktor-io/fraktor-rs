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

//! Precedence between a clear of a durable state store and the writes that are still open
//! (`PersistenceTestKitDurableStateStore.scala:56-62,81-88`).

#[cfg(test)]
#[path = "clear_generation_test.rs"]
mod tests;

/// How many clears a durable state store has seen at some moment.
///
/// Pekko's store has a write when the call that begins it returns, so a clear always comes after
/// every write that has begun. A store that finishes a write later notes the generation at which
/// the write began, and asks [`ClearGeneration::is_overtaken`] before it stores anything.
///
/// The default is the generation before any clear. It also stands for "never cleared".
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ClearGeneration {
  raw: u64,
}

impl ClearGeneration {
  /// Returns the generation of the next clear, or `None` after `u64::MAX` clears.
  #[must_use]
  pub const fn next(self) -> Option<Self> {
    match self.raw.checked_add(1) {
      | Some(raw) => Some(Self { raw }),
      | None => None,
    }
  }

  /// Returns `true` when a clear followed a write that began at `self`, so that the write must
  /// leave nothing behind.
  ///
  /// `last_of_all` is the generation of the last clear of the whole store, and `last_of_id` that of
  /// the last clear of the persistence id of the write.
  #[must_use]
  pub const fn is_overtaken(self, last_of_all: Self, last_of_id: Self) -> bool {
    self.raw < last_of_all.raw || self.raw < last_of_id.raw
  }
}
