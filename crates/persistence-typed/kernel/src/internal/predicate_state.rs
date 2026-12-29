// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Which state the snapshot predicate of a write sees.

/// Pekko asks `snapshotWhen` with another state for `Effect.persist(event)` than for
/// `Effect.persist(events)` (`Running.scala:573,617-618`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PredicateState {
  /// The state after the event: a single event.
  AfterEvent,
  /// The state before the event: a batch, also one of a single event.
  BeforeEvent,
}
