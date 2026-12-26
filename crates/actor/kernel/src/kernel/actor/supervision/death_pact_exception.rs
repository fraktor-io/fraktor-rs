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

//! The failure an actor raises when it leaves `Terminated` unhandled.

use alloc::format;
use alloc::string::String;
use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;
use core::error;

/// The failure of an actor that received [`Terminated`](crate::kernel::actor::Terminated) and
/// left it unhandled.
///
/// Mirrors `org.apache.pekko.actor.DeathPactException`, which `Actor.unhandled`
/// throws for a `Terminated(dead)` message with the text
/// `"Monitored actor [<dead>] terminated"`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DeathPactException {
  dead: ActorRef,
  message: String,
}

impl DeathPactException {
  /// Creates the exception for the terminated actor `dead`.
  ///
  /// Mirrors Pekko's `private[pekko]` constructor on `DeathPactException`.
  pub(crate) fn new(dead: ActorRef) -> Self {
    let message = format!("Monitored actor [{dead}] terminated");
    Self { dead, message }
  }

  /// Returns the handle of the monitored actor that terminated.
  pub fn dead(&self) -> &ActorRef {
    &self.dead
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for DeathPactException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for DeathPactException {}
