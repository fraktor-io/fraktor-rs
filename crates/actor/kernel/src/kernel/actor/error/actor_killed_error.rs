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

//! The failure an actor raises when it receives `Kill`.

use alloc::string::String;
use alloc::vec::Vec;
use core::error;
use core::fmt;

use crate::kernel::actor::supervision::{StackTraceElement, Throwable};

/// The failure of an actor that received [`Kill`](crate::kernel::actor::Kill).
///
/// Mirrors `org.apache.pekko.actor.ActorKilledException`, the exception
/// `ActorCell` throws for a `Kill` message, carrying the message `Kill`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ActorKilledError {
  message: String,
  /// The frames of the sender, when the failure came from another system.
  stack_trace: Vec<StackTraceElement>,
}

impl ActorKilledError {
  /// Creates the exception with `message`.
  ///
  /// Pekko keeps this constructor `private[pekko]` (`Actor.scala:177`), and
  /// remoting calls it by reflection for a failure that arrives
  /// (`ThrowableSupport.scala:91-98`). A stopped scatter-gather reply address
  /// fails its ask with the message `Stopped`, as Pekko's
  /// `PromiseActorRef.stop` does.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into(), stack_trace: Vec::new() }
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for ActorKilledError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for ActorKilledError {}

impl Throwable for ActorKilledError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
