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
/// Mirrors `TimerSchedulerImpl.interceptTimerMsg` (`TimerSchedulerImpl.scala:162-187`)
/// and `crates/actor-typed/kernel/specs/interface/actor_timers_real_system_contract.qnt` (`receive`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerInterceptDecision {
  /// Deliver the timer's message and remove the single-shot timer entry.
  DeliverAndRemove,
  /// Deliver the timer's message and keep the repeating timer entry active.
  DeliverAndKeep,
  /// Discard the `TimerMsg` because no timer is registered for its key.
  DropRemoved,
  /// Discard the `TimerMsg` because it belongs to an earlier restarted
  /// instance of the actor.
  DropOldInstance,
  /// Discard the `TimerMsg` because the key was restarted with a newer
  /// generation.
  DropOldGeneration {
    /// The generation of the timer that is active for the key.
    expected: u64,
  },
}

impl TimerInterceptDecision {
  /// Decides how to handle a `TimerMsg` carrying `msg_owner` and
  /// `msg_generation` against an actor owned by `expected_owner` and an active
  /// timer entry (`active_generation == 0` means the key is inactive).
  ///
  /// Checks key first, then owner, then generation, matching Pekko
  /// (`TimerSchedulerImpl.scala:162-187`).
  #[must_use]
  pub fn decide(
    expected_owner: usize,
    msg_owner: usize,
    active_generation: u64,
    msg_generation: u64,
    repeat: bool,
  ) -> Self {
    if active_generation == 0 {
      return Self::DropRemoved;
    }
    if msg_owner != expected_owner {
      return Self::DropOldInstance;
    }
    if active_generation != msg_generation {
      return Self::DropOldGeneration { expected: active_generation };
    }
    if repeat {
      Self::DeliverAndKeep
    } else {
      Self::DeliverAndRemove
    }
  }
}
