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

//! Pure two-tier shell/actor event budget accounting (`ActorGraphInterpreter.scala:718-722,839-861`).

/// Computes the two-tier event budget shared between an [`ActorGraphInterpreter`] turn
/// (`SyncProcessingLimit`) and an individual [`GraphInterpreterShell`] (`InputBuffer.max * 16`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShellEventBudget;

impl ShellEventBudget {
  /// Multiplier applied to `InputBuffer.max` to compute `shellEventLimit`
  /// (`ActorGraphInterpreter.scala:718`).
  pub const SHELL_EVENT_LIMIT_MULTIPLIER: u32 = 16;

  /// Computes `shellEventLimit = max(1, input_buffer_max) * 16` (`ActorGraphInterpreter.scala:718`).
  #[must_use]
  pub const fn shell_event_limit(input_buffer_max: u32) -> u32 {
    let clamped = if input_buffer_max == 0 { 1 } else { input_buffer_max };
    if clamped > u32::MAX / Self::SHELL_EVENT_LIMIT_MULTIPLIER {
      u32::MAX
    } else {
      clamped * Self::SHELL_EVENT_LIMIT_MULTIPLIER
    }
  }

  /// Computes the interpreter step limit `min(actor_limit, shell_limit)`
  /// (`ActorGraphInterpreter.scala:841`).
  #[must_use]
  pub const fn interpreter_limit(actor_limit: u32, shell_limit: u32) -> u32 {
    if actor_limit < shell_limit {
      actor_limit
    } else {
      shell_limit
    }
  }

  /// Computes the remaining actor turn quota `actor_limit - interpreter_limit + remaining`
  /// (`ActorGraphInterpreter.scala:843`), clamped so malformed inputs never underflow or overflow.
  #[must_use]
  pub const fn remaining_actor_quota(actor_limit: u32, interpreter_limit: u32, remaining: u32) -> u32 {
    let clamped_interp = if interpreter_limit > actor_limit { actor_limit } else { interpreter_limit };
    let clamped_rem = if remaining > clamped_interp { clamped_interp } else { remaining };
    (actor_limit - clamped_interp) + clamped_rem
  }

  /// Returns `true` when the actor must yield its turn via a self-sent `Resume` message rather
  /// than short-circuiting a `ResumeShell` (`ActorGraphInterpreter.scala:861`).
  #[must_use]
  pub const fn should_yield_turn(remaining_quota: u32) -> bool {
    remaining_quota == 0
  }
}
