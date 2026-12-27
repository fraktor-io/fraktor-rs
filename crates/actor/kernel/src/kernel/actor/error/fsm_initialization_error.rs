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

//! Why a state machine could not enter its first state.

use core::error;
use core::fmt;

use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::supervision::ActorError;

/// Why [`Fsm::initialize`](crate::kernel::actor::fsm::Fsm::initialize) failed.
///
/// Stands for the exceptions that leave `FSM.initialize()`
/// (`FSM.scala:700-702`). Each variant prints the text of the original's
/// exception.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FsmInitializationError {
  /// [`Fsm::start_with`](crate::kernel::actor::fsm::Fsm::start_with) was not
  /// called before, which is the `IllegalStateException` of `initialize`.
  NotStarted,
  /// The scheduler refused the timeout of the first state
  /// (`FSM.scala:901-911`). The machine is in that state already.
  Schedule(ScheduleError),
  /// A transition handler failed when it heard of the move into the first
  /// state (`FSM.scala:894-900`). The handlers and the listeners after it have
  /// not heard of the move.
  TransitionHandler(ActorError),
}

impl fmt::Display for FsmInitializationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotStarted => formatter.write_str("You must call `startWith` before calling `initialize`"),
      | Self::Schedule(refusal) => fmt::Display::fmt(refusal, formatter),
      | Self::TransitionHandler(failure) => fmt::Display::fmt(failure, formatter),
    }
  }
}

impl error::Error for FsmInitializationError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    match self {
      | Self::NotStarted => None,
      | Self::Schedule(refusal) => Some(refusal),
      | Self::TransitionHandler(failure) => failure.as_source(),
    }
  }
}

impl From<ScheduleError> for FsmInitializationError {
  fn from(refusal: ScheduleError) -> Self {
    Self::Schedule(refusal)
  }
}
