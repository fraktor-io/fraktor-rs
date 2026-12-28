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

use core::{convert::Infallible, ptr};
use std::{
  fmt,
  panic::{self, AssertUnwindSafe},
};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::Props,
};

type Work = Box<dyn FnOnce(&mut dyn ActorContext<TestKitCommand>) + Send>;

/// A message to the guardian of an [`ActorTestKit`](crate::actor_test_kit::ActorTestKit).
///
/// Mirrors `ActorTestKitGuardian.TestKitCommand` (`TestKitUtils.scala:31-70`).
/// Spawn and stop commands carry their `AskPattern` `reply_to` reference so the
/// guardian answers through typed messaging rather than shared mutable state.
pub struct TestKitCommand {
  work: Work,
}

impl TestKitCommand {
  /// Creates a spawn command that runs `spawn` in the guardian's context and
  /// replies with the spawned [`ActorRef<T>`] to `reply_to`.
  ///
  /// Mirrors `ActorTestKitGuardian.SpawnActor` / `SpawnActorAnonymous` and
  /// `handleSpawnException` (`TestKitUtils.scala:31-70`).
  pub(crate) fn spawn_with<T: Send + 'static>(
    props: Props,
    spawn: impl FnOnce(&mut dyn ActorContext<TestKitCommand>) -> ActorRef<T> + Send + 'static,
    reply_to: ActorRef<ActorRef<T>>,
  ) -> Self {
    Self {
      work: Box::new(move |context: &mut dyn ActorContext<TestKitCommand>| {
        let actor = match panic::catch_unwind(AssertUnwindSafe(|| spawn(&mut *context))) {
          | Ok(actor) => actor,
          | Err(payload) => {
            let cause = FailureCause::from(ActorError::from_panic_payload(payload));
            context.log().error_with_cause(&format!("Spawn failed, props [{props:?}]"), cause);
            context.spawn_anonymous(Behaviors::stopped())
          },
        };
        reply_to.tell(actor);
      }),
    }
  }

  /// Creates a stop command that watches `target` with `ActorStopped` and stops
  /// it, replying with `()` to `reply_to` once `target` terminates.
  ///
  /// Mirrors `ActorTestKitGuardian.StopActor` and `ActorStopped`
  /// (`TestKitUtils.scala:35-36,52-58`).
  pub(crate) fn stop(target: ActorRef<Infallible>, reply_to: ActorRef<()>) -> Self {
    Self {
      work: Box::new(move |context: &mut dyn ActorContext<TestKitCommand>| {
        context.watch_with(&target, Self::actor_stopped(reply_to));
        context.stop(&target);
      }),
    }
  }

  fn actor_stopped(reply_to: ActorRef<()>) -> Self {
    Self {
      work: Box::new(move |_context: &mut dyn ActorContext<TestKitCommand>| {
        reply_to.tell(());
      }),
    }
  }

  /// Returns the behavior of the test kit's guardian.
  ///
  /// Mirrors `ActorTestKitGuardian.testKitGuardian` (`TestKitUtils.scala:40-59`).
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
/// `stop` registers an `ActorStopped` command as the termination message of the
/// actor it stops, and the kernel compares a second registration with the
/// first. Each command carries its own reply reference and equals no other.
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
