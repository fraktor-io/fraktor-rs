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

//! The messages a machine's own timers send to it.

use alloc::string::String;

use crate::kernel::actor::timer::TimerOwnerId;
use crate::kernel::message::Message;

/// How a named timer repeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FsmTimerMode {
  /// Fires once.
  Single,
  /// Fires again one delay after each firing.
  FixedDelay,
  /// Fires again one interval after the previous deadline.
  FixedRate,
}

/// What a timer of a machine sends to it when it comes due.
///
/// Mirrors the two messages of `FSM`: `Timer` (`FSM.scala:134-137`) and
/// `TimeoutMarker` (`FSM.scala:904`). Either can wait in the mailbox while the
/// machine replaces or cancels the timer behind it, so the machine compares it
/// with the timers it holds when it takes it (`FSM.scala:818-833`).
#[derive(Debug)]
pub(crate) enum FsmTimerMark {
  /// A named timer came due.
  Named {
    /// The instance that started the timer (`owner eq this`): an instance
    /// drops what a timer of the one before it left in the mailbox.
    owner: TimerOwnerId,
    /// The name the timer was started under.
    name: String,
    /// The generation the timer was started with.
    generation: u64,
    /// How the timer repeats.
    mode: FsmTimerMode,
    /// The event the machine handles.
    message: Message,
  },
  /// The state timer came due. It names no instance, as `TimeoutMarker` does
  /// not: one that a restart leaves behind counts when the new instance has
  /// reached the same generation.
  StateTimeout {
    /// The generation the state timer was armed with.
    generation: u64,
  },
}
