// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Exception raised when a watched actor terminates and the watcher does not handle `Terminated`.

use core::{convert::Infallible, error::Error, fmt};

use crate::actor_ref::ActorRef;

/// Failure raised when a watched actor stops and the watcher leaves
/// [`Signal::Terminated`](crate::behavior::Signal::Terminated) or
/// [`Signal::ChildFailed`](crate::behavior::Signal::ChildFailed) unhandled.
///
/// Mirrors `org.apache.pekko.actor.typed.DeathPactException`. Can be handled
/// by `Behaviors::supervise(behavior).on_failure::<DeathPactException>(...)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeathPactException {
  target: ActorRef<Infallible>,
}

impl DeathPactException {
  /// Creates a death pact failure for `target`.
  #[must_use]
  pub fn new(target: ActorRef<Infallible>) -> Self {
    Self { target }
  }

  /// Returns the terminated actor reference that triggered the death pact.
  #[must_use]
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }
}

impl fmt::Display for DeathPactException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Death pact with {:?} was triggered", self.target)
  }
}

impl Error for DeathPactException {}
