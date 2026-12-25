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

//! The failure an actor raises when it cannot finish its initialization.

use alloc::string::String;
use core::{error, fmt};

/// The failure of an actor that could not finish its initialization.
///
/// Mirrors `org.apache.pekko.actor.ActorInitializationException`
/// (`actor/Actor.scala:191-213`). An actor that initializes itself over several
/// messages returns it from `receive`, as `Eventsourced` throws it when
/// `RecoveryCompleted` fails (`Eventsourced.scala:795-803`). The parent's
/// decider then sees [`FailureKind::Initialization`](crate::kernel::actor::supervision::FailureKind::Initialization),
/// which the default decider answers with `Stop`. The cause is the one given to
/// [`ActorError::with_cause`](crate::kernel::actor::supervision::ActorError::with_cause).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInitializationException {
  message: String,
}

impl ActorInitializationException {
  /// Creates the exception with `message`.
  #[must_use]
  pub const fn new(message: String) -> Self {
    Self { message }
  }
}

impl fmt::Display for ActorInitializationException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for ActorInitializationException {}
