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

//! What an actor does with the behavior an input returned.

use crate::behavior::BehaviorTag;

/// What a typed actor does with the behavior its current behavior returned
/// for an input.
///
/// Mirrors `ActorAdapter.next` with `Behavior.canonicalize` folded in:
/// `unhandled` keeps the current behavior and reports the input unhandled, a
/// failed behavior fails the actor, `stopped` stops it, `same` keeps the
/// current behavior, a deferred behavior is built, and any other behavior
/// replaces the current one.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum NextBehaviorStep {
  /// The current behavior stays (`same`).
  KeepCurrent,
  /// The current behavior stays, and the input is unhandled.
  Unhandled,
  /// The actor fails with the cause of the failed behavior.
  Fail,
  /// The actor stops.
  Stop,
  /// The deferred behavior is built against the current one.
  Resolve,
  /// The returned behavior replaces the current one.
  Replace,
}

impl NextBehaviorStep {
  /// Returns the step for a returned behavior of kind `tag`.
  pub const fn of(tag: BehaviorTag) -> Self {
    match tag {
      | BehaviorTag::Same => Self::KeepCurrent,
      | BehaviorTag::Unhandled => Self::Unhandled,
      | BehaviorTag::Failed => Self::Fail,
      | BehaviorTag::Stopped => Self::Stop,
      | BehaviorTag::Deferred => Self::Resolve,
      | BehaviorTag::Extensible | BehaviorTag::Intercepted | BehaviorTag::Empty | BehaviorTag::Ignore => Self::Replace,
    }
  }
}
