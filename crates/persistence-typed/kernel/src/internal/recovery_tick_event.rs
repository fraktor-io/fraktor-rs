// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal timer tick fired during snapshot loading or event replay (`InternalProtocol.RecoveryTickEvent`).

/// Timer notification sent to the effector actor to enforce `recovery-event-timeout`
/// (`EventSourcedBehaviorImpl.scala:318`, `BehaviorSetup.scala:142-151`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RecoveryTickEvent {
  /// `true` when checking snapshot load timeout; `false` for repeating event replay ticks.
  pub(crate) snapshot: bool,
  /// Monotonic timer generation so stale ticks from a cancelled timer are ignored.
  pub(crate) generation: u64,
  /// Writer instance id of the incarnation that scheduled this tick.
  pub(crate) actor_instance_id: i32,
}
