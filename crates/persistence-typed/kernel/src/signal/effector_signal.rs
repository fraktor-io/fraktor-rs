// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Unified signal delivered to an effector's configured signal handler.

use fraktor_actor_typed_kernel::behavior::Signal;

use super::EventSourcedSignal;

/// A signal delivered to the handler registered via
/// [`EventSourcedEffectorConfig::with_signal_handler`](crate::EventSourcedEffectorConfig::with_signal_handler).
///
/// Mirrors Pekko's `EventSourcedBehavior.receiveSignal`, where `EventSourcedSignal` extends
/// `Signal` so one handler receives both actor lifecycle signals (including during recovery,
/// `ReplayingEvents.scala:122-129`) and persistence signals (`EventSourcedSignal.scala`).
#[derive(Clone, Debug)]
pub enum EffectorSignal {
  /// Standard typed actor lifecycle or watch signal (`PreRestart`, `PostStop`, `Terminated`, etc.).
  Actor(Signal),
  /// Persistence lifecycle signal (`RecoveryCompleted`, `RecoveryFailed`, `JournalPersistFailed`,
  /// `JournalPersistRejected`, `SnapshotCompleted`, `SnapshotFailed`, deletion signals).
  Persistence(EventSourcedSignal),
}
