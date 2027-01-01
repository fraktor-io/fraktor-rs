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

//! How a [`SystemDriver`](super::SystemDriver) finishes driving an actor system.

use crate::kernel::actor::actor_system::termination::TerminationFailure;
use crate::kernel::actor::Terminated;

/// How a [`SystemDriver`](super::SystemDriver) finishes driving an actor system.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveEnd {
  /// The system terminated normally and `when_terminated` completed.
  Terminated(Terminated),
  /// The system terminated and `when_terminated` failed, because a log handler
  /// panicked at the report of a termination callback, or of the scheduler.
  Failed(TerminationFailure),
  /// The system was forcibly released without completing `when_terminated`,
  /// such as after a failure of the root guardian `/` followed by dropping
  /// the owning `ActorSystem`.
  Released,
}

impl From<Result<Terminated, TerminationFailure>> for DriveEnd {
  fn from(outcome: Result<Terminated, TerminationFailure>) -> Self {
    match outcome {
      | Ok(end) => Self::Terminated(end),
      | Err(failure) => Self::Failed(failure),
    }
  }
}
