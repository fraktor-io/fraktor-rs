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

//! The error a system raises when it refuses a termination callback.

use core::error;
use core::fmt;

/// The error a system returns when it no longer accepts a termination
/// callback.
///
/// Mirrors `java.util.concurrent.RejectedExecutionException` thrown by Pekko
/// `TerminationCallbacks`. Pekko throws it from `registerOnTermination` once
/// the termination callbacks have started, because the deadline that closes
/// registration and the first callback are one atomic step. The port returns
/// it from `ActorSystem::register_on_termination` and
/// `WeakActorSystem::register_on_termination`, so a caller can react to the
/// refusal without unwinding.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RejectedExecutionException {
  message: &'static str,
}

impl RejectedExecutionException {
  /// Creates the error for a system that has already terminated or has
  /// begun running its termination callbacks.
  pub fn actor_system_already_terminated() -> Self {
    Self { message: "ActorSystem already terminated." }
  }

  /// Creates the error for a dispatcher executor that rejected scheduling a
  /// mailbox twice (`Dispatcher.scala:146-171`).
  pub fn execution_rejected() -> Self {
    Self { message: "registerForExecution was rejected twice!" }
  }
}

impl fmt::Display for RejectedExecutionException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.message)
  }
}

impl error::Error for RejectedExecutionException {}
