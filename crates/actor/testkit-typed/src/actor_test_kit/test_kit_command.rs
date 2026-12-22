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

//! What the guardian of a test kit is asked to do.

/// The work a test kit asks its guardian to do in the guardian's context.
use core::ptr;
use std::fmt;

use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
type Work = Box<dyn FnOnce(&mut dyn ActorContext<TestKitCommand>) + Send>;

/// A message to the guardian of an [`ActorTestKit`](crate::actor_test_kit::ActorTestKit).
///
/// Mirrors `ActorTestKitGuardian.TestKitCommand`. Pekko's commands
/// (`SpawnActor`, `SpawnActorAnonymous`, `StopActor`, `ActorStopped`) each
/// carry a typed behavior or reference of their own type; a command here
/// carries the work itself, which the guardian runs in its context, and
/// answers through what the work captured.
pub struct TestKitCommand {
  work: Work,
}

impl TestKitCommand {
  /// Creates the command that runs `work` in the guardian's context.
  pub(crate) fn new(work: impl FnOnce(&mut dyn ActorContext<TestKitCommand>) + Send + 'static) -> Self {
    Self { work: Box::new(work) }
  }

  /// Returns the behavior of the test kit's guardian.
  ///
  /// Mirrors `ActorTestKitGuardian.testKitGuardian`.
  #[must_use]
  pub fn guardian() -> Behavior<TestKitCommand> {
    Behaviors::receive(|context, command: TestKitCommand| {
      (command.work)(context);
      Behaviors::same()
    })
  }
}

/// A command equals only itself.
///
/// `stop` registers a command as the termination message of the actor it
/// stops, and the kernel compares a second registration with the first.
/// Pekko's `StopActor` registers `ActorStopped(reply)` with a reply
/// reference of its own `ask`, so two stops never register equal messages;
/// each command here carries work of its own, and is equal to no other.
impl PartialEq for TestKitCommand {
  fn eq(&self, other: &Self) -> bool {
    ptr::eq(self, other)
  }
}

impl fmt::Debug for TestKitCommand {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("TestKitCommand")
  }
}
