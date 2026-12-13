// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure intercept decision for real-system typed timers.

/// The outcome of checking an incoming `TimerMsg` against an actor's active
/// timer entry.
///
/// Mirrors `TimerSchedulerImpl.interceptTimerMsg` and
/// `crates/fraktor-actor-typed/specs/actor_timers_real_system.qnt` (`receive`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TimerInterceptDecision {
  /// Deliver the timer's message and remove the single-shot timer entry.
  DeliverAndRemove,
  /// Deliver the timer's message and keep the repeating timer entry active.
  DeliverAndKeep,
  /// Discard the `TimerMsg` because its owner, key, or generation is stale.
  Drop,
}

impl TimerInterceptDecision {
  /// Decides how to handle a `TimerMsg` carrying `msg_owner` and
  /// `msg_generation` against an actor owned by `expected_owner` and an active
  /// timer entry (`active_generation == 0` means the key is inactive).
  ///
  /// Mirrors `actor_timers_real_system.qnt` (`receive`).
  pub(crate) fn decide(
    expected_owner: usize,
    msg_owner: usize,
    active_generation: u64,
    msg_generation: u64,
    repeat: bool,
  ) -> Self {
    if msg_owner != expected_owner {
      return Self::Drop;
    }
    if active_generation == 0 {
      return Self::Drop;
    }
    if active_generation != msg_generation {
      return Self::Drop;
    }
    if repeat {
      Self::DeliverAndKeep
    } else {
      Self::DeliverAndRemove
    }
  }
}
