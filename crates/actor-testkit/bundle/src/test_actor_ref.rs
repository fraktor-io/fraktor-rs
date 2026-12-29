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

//! A handle on a running actor that a test reads and drives directly.
//!
//! Mirrors `org.apache.pekko.testkit.TestActorRef`.

mod calling_thread_dispatcher_id;
mod start_wait_step;
mod test_actor_ref_impl;

pub use calling_thread_dispatcher_id::CALLING_THREAD_DISPATCHER_ID;
pub(crate) use start_wait_step::StartWaitStep;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;

#[cfg(test)]
#[path = "test_actor_ref_test.rs"]
mod tests;

/// A handle on a running actor that a test reads and drives directly.
///
/// Mirrors `org.apache.pekko.testkit.TestActorRef`: the actor starts on
/// the calling-thread dispatcher when its recipe names none, a test
/// reads a copy of the actor's state instead of the actor itself (the
/// port does not hand the actor out), and `receive` runs the behaviour
/// once outside the mailbox.
///
/// A reference built in a system that does not know the
/// calling-thread dispatcher -- one a plain `ActorSystem::new` built,
/// without the testkit's setup -- is refused with
/// [`ActorCreationError::Configuration`](fraktor_actor_kernel::kernel::actor::error::ActorCreationError::Configuration), as Pekko refuses it when the
/// testkit's `reference.conf` is absent.
pub struct TestActorRef {
  actor_ref: ActorRef,
  handle: ActorHandle,
  name: String,
  supervisor: ActorRef,
  system: WeakActorSystem,
  dead_letters: ActorRef,
}
