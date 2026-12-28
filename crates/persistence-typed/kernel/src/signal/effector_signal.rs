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
