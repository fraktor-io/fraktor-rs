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

//! Entry point that starts typed actor systems on the standard library.

use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, dispatch::DispatcherPrerequisites};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behavior};

/// Starts typed actor systems on the standard library.
#[derive(Debug, Clone, Copy, Default)]
pub struct TypedActorBundle;

impl TypedActorBundle {
  /// Creates a system named `name` on the standard library, whose user guardian
  /// runs `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem.create(guardianBehavior, name)`
  /// (`ActorSystem.scala:265-266`). The caller drives the system, as
  /// [`create_with_setup`](Self::create_with_setup) says.
  ///
  /// # Panics
  ///
  /// Panics as [`ActorSystem::with_setup`] does, such as when `name` is not a
  /// valid system name.
  pub fn create<T: Send + 'static>(guardian_behavior: Behavior<T>, name: &str) -> ActorSystem<T> {
    Self::create_with_setup(guardian_behavior, name, ActorSystemSetup::empty())
  }

  /// Creates a system named `name` on the standard library, configured by
  /// `setup`, whose user guardian runs `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem.create(guardianBehavior, name, setups)`
  /// (`ActorSystem.scala:284-285`). The system gets
  /// [`std_dispatcher_prerequisites`], unless `setup` has a
  /// [`DispatcherPrerequisites`], so any thread may send to it, and its system
  /// actors run on threads of their own.
  ///
  /// The caller drives the other actors. Those of the default dispatcher run in
  /// [`run_until_idle`](ActorSystem::run_until_idle) and
  /// [`close`](ActorSystem::close), on the thread that calls them, unless `setup`
  /// registers an executor for that dispatcher. `run_until_idle` does not wait for
  /// the system actors, so end the system with `close`.
  ///
  /// # Panics
  ///
  /// Panics as [`ActorSystem::with_setup`] does, such as when `name` is not a
  /// valid system name or an extension of `setup` cannot be created.
  pub fn create_with_setup<T: Send + 'static>(
    guardian_behavior: Behavior<T>,
    name: &str,
    setup: ActorSystemSetup,
  ) -> ActorSystem<T> {
    let setup = if setup.get::<DispatcherPrerequisites>().is_none() {
      setup.with_setup(std_dispatcher_prerequisites())
    } else {
      setup
    };
    ActorSystem::with_setup(guardian_behavior, name, Arc::new(ChannelBoundary::new()), setup)
  }
}
