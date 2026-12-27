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

//! The refusal of a stage actor.

use core::{error::Error, fmt, time::Duration};

/// Why a stage gets no stage actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StageActorError {
  /// No stream supervisor hosts the actor (`GraphStage.scala:318-337`).
  NoSupervisor,
  /// The interpreter of the stage does not run yet (`GraphStage.scala:618-621,1589-1599`).
  NoInterpreter,
  /// The stream supervisor has no cell, because its parent has not started it, and the host cannot
  /// block a caller that would wait for it. Pekko throws an `IllegalStateException` (`GraphStage.scala:325-331`).
  SupervisorNotStarted,
  /// The stream supervisor did not start within `pekko.actor.creation-timeout`, which this holds
  /// (`GraphStage.scala:322-324`). This is also the outcome when its parent ended on a thread before it
  /// started the supervisor.
  SupervisorTimedOut(Duration),
}

impl fmt::Display for StageActorError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoSupervisor => f.write_str("a stage actor needs a stream supervisor (Materializer.supervisor)"),
      | Self::NoInterpreter => f.write_str("a lazy stage actor needs a running interpreter"),
      | Self::SupervisorNotStarted => f.write_str("Stream supervisor must be a local actor, was not started"),
      | Self::SupervisorTimedOut(timeout) => write!(f, "Stream supervisor did not start within {timeout:?}"),
    }
  }
}

impl Error for StageActorError {}
