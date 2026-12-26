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

//! Control messages for [`ActorGraphInterpreter`](super::ActorGraphInterpreter)
//! (`ActorGraphInterpreter.scala:61-152,980-1055`).

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSuppression;

use super::{BoundaryEnvelope, GraphInterpreterShell};
use crate::kernel::boundary::SendBox;

/// Control messages waking the [`ActorGraphInterpreter`](super::ActorGraphInterpreter) island actor.
pub(crate) enum ActorGraphInterpreterCommand {
  /// One event for one stage of one hosted shell (`ActorGraphInterpreter.BoundaryEvent`): a signal
  /// of another island (`OnNext`, `OnNextBatch`, `OnComplete`, `OnError`, `RequestMore`, `Cancel`) or
  /// an `AsyncInput`.
  BoundaryEvent(SendBox<BoundaryEnvelope>),
  /// Registers a subfused [`GraphInterpreterShell`] on this island actor (`registerShell`).
  RegisterShell(SendBox<Box<GraphInterpreterShell>>),
  /// A scheduled stage timer deadline arrived; fire due timers and re-arm the next deadline.
  TimerTick,
  /// A stage scheduled a timer; synchronize the actor's scheduler timer with the earliest deadline.
  RescheduleTimers,
  /// Continues a suspended shell that spent the turn's limit, in a turn of its own
  /// (`ActorGraphInterpreter.ResumeShell`, `ActorGraphInterpreter.scala:654-662,860`).
  ResumeShell(u64),
  /// Yielded turn resume (`ActorGraphInterpreter.Resume`, `ActorGraphInterpreter.scala:1052-1054`).
  Resume,
  /// Stop the island actor abruptly, invoking `post_stop` to abort any live shells.
  Shutdown,
}

impl fmt::Debug for ActorGraphInterpreterCommand {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::BoundaryEvent(_) => f.write_str("BoundaryEvent(..)"),
      | Self::RegisterShell(_) => f.write_str("RegisterShell(..)"),
      | Self::TimerTick => f.write_str("TimerTick"),
      | Self::RescheduleTimers => f.write_str("RescheduleTimers"),
      | Self::ResumeShell(shell_id) => write!(f, "ResumeShell({shell_id})"),
      | Self::Resume => f.write_str("Resume"),
      | Self::Shutdown => f.write_str("Shutdown"),
    }
  }
}

impl DeadLetterSuppression for ActorGraphInterpreterCommand {}
