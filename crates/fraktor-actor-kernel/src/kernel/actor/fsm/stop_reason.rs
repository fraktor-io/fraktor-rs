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

//! Why a finite state machine stopped.

use crate::kernel::message::Message;

/// Why an [`Fsm`](crate::kernel::actor::fsm::Fsm) stopped.
///
/// Mirrors `org.apache.pekko.actor.FSM.Reason`, whose variants are
/// `Normal`, `Shutdown`, and `Failure(cause: Any)`. The port carries the
/// failure's cause as a [`Message`], the same container it uses for the
/// replies and timer messages a machine holds, so any `Any + Send + Sync`
/// cause can be kept without naming a concrete error type.
use core::any::Any;
use core::fmt;
#[derive(Clone, Debug)]
pub enum FsmStopReason {
  /// The state function asked the machine to stop.
  Normal,
  /// The machine is stopping because its actor is shutting down.
  Shutdown,
  /// The machine is stopping because of a failure.
  Failure(Message),
}

impl FsmStopReason {
  /// Builds a failure reason that keeps `cause`.
  ///
  /// Mirrors `FSM.Failure(cause)`: the cause is kept as the given value, so
  /// a later termination report can inspect its concrete type again.
  pub fn failure<C: Any + Send + Sync>(cause: C) -> Self {
    Self::Failure(Message::new(cause))
  }
}

impl fmt::Display for FsmStopReason {
  /// Prints the reason as the original's `toString` does: `Normal`,
  /// `Shutdown`, and `Failure(<cause>)`, the case class form of
  /// `FSM.Failure`, with the cause's text.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Normal => formatter.write_str("Normal"),
      | Self::Shutdown => formatter.write_str("Shutdown"),
      | Self::Failure(cause) => write!(formatter, "Failure({})", cause.display_text()),
    }
  }
}
