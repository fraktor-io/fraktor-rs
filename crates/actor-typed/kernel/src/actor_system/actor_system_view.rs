// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Object-safe view of a typed actor system.

use alloc::sync::Arc;
use core::convert::Infallible;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_system::coordinated_shutdown::CoordinatedShutdown},
  sync::Arc as KernelArc,
};

use crate::{
  actor_ref::ActorRef,
  actor_system::{ActorSystem, Settings},
  eventstream::EventStreamCommand,
  receptionist::ReceptionistCommand,
};

/// Read-only view of a typed actor system exposed through
/// [`ActorContext::system`](crate::context::ActorContext::system).
///
/// Mirrors the `ActorSystem[Nothing]` handle returned by Pekko's
/// `ActorContext.system` (`scaladsl/ActorContext.scala:81`), while remaining
/// `no_std` and object-safe. An actor that runs in a classic system creates the
/// typed adapter of that system with its first call of `ActorContext::system`,
/// unless the adapter exists (`ActorContextAdapter.scala:65`).
pub trait ActorSystemView {
  /// Returns the name of this actor system.
  ///
  /// Mirrors `ActorSystem.name`.
  fn name(&self) -> &str;

  /// Returns the settings this actor system was created with.
  ///
  /// Mirrors `ActorSystem.settings` (`ActorSystem.scala:57`). The port has no
  /// HOCON configuration: an actor reads what Pekko's `settings.config` holds
  /// from the typed setups of [`Settings::setup`].
  ///
  /// # Panics
  ///
  /// Panics when the view is of a real system that has already been dropped.
  fn settings(&self) -> Settings;

  /// Returns the root address of this actor system.
  ///
  /// Mirrors `ActorSystem.address`.
  fn address(&self) -> &Address;

  /// Returns the path of the user guardian of this actor system.
  ///
  /// Mirrors `ActorSystem.path`.
  fn path(&self) -> &ActorPath;

  /// Returns whether this actor system has terminated.
  ///
  /// Mirrors `ActorSystem.isTerminated` and `ActorSystemStub.isTerminated`.
  fn is_terminated(&self) -> bool;

  /// Returns the service receptionist of this system.
  ///
  /// For a real system this is [`Receptionist::get`](crate::receptionist::Receptionist::get),
  /// with the same conditions: a classic system that did not select
  /// [`Receptionist::preparation`](crate::receptionist::Receptionist::preparation)
  /// panics on a concurrent first access on an execution host that cannot
  /// wait, and selecting the preparation avoids it.
  fn receptionist(&self) -> ActorRef<ReceptionistCommand>;

  /// Returns the main event stream of this system, which accepts
  /// [`EventStreamCommand`]s.
  ///
  /// Mirrors `ActorSystem.eventStream`. For a real system this is
  /// [`EventStream::get`](crate::eventstream::EventStream::get).
  fn event_stream(&self) -> ActorRef<EventStreamCommand>;

  /// Returns whether this actor system has finished startup initialization.
  ///
  /// Mirrors the initialization state checked by `ActorSystemImpl.assertInitialized`.
  fn is_initialized(&self) -> bool {
    true
  }

  /// Panics if this actor system has not finished startup initialization.
  ///
  /// Mirrors `ActorSystemImpl.assertInitialized`.
  fn assert_initialized(&self) {
    assert!(self.is_initialized(), "ActorSystem is not yet initialized");
  }
  /// Returns an actor reference that ignores all incoming messages.
  ///
  /// Mirrors `ActorSystem.ignoreRef` (`ActorSystem.scala:179`). Callers that
  /// need a specific message type `U` can call [`ActorRef::unsafe_upcast`] or
  /// [`ActorRef::ignore`].
  fn ignore_ref(&self) -> ActorRef<Infallible> {
    ActorRef::ignore()
  }

  /// Returns a handle to the live typed [`ActorSystem`] backing this view, or
  /// `None` when backed by a stubbed test system or by a system that has already
  /// been dropped.
  fn as_typed_system(&self) -> Option<Arc<ActorSystem<Infallible>>> {
    None
  }

  /// Returns the [`CoordinatedShutdown`] of this actor system, creating and
  /// publishing it on the first call, or `None` when backed by a stubbed test
  /// system or by a system that has already been dropped.
  ///
  /// Mirrors `CoordinatedShutdown(context.system)`
  /// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:190-192`,
  /// `docs/src/test/scala/docs/actor/typed/CoordinatedActorShutdownSpec.scala:54`).
  fn coordinated_shutdown(&self) -> Option<KernelArc<CoordinatedShutdown>> {
    None
  }
}
