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

//! The entries of an actor system that reach its guardians: a system
//! created around a guardian of its own, the guardians' handles, and the
//! actors of `/system`.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::actor_name_arg::ActorNameArg;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::error::InvalidActorNameError;
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::Props;
use crate::kernel::executor::Executor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;

impl ActorSystem {
  /// Creates a running actor system as [`with_setup`](Self::with_setup)
  /// does, whose `/user` guardian is the actor `guardian` describes.
  ///
  /// Mirrors the `guardianProps` argument of Pekko's `ActorSystemImpl`
  /// (`ActorSystem.scala:827-834`), which the typed `ActorSystem` uses to
  /// create its system around the guardian behavior. The original keeps the
  /// argument internal to Pekko; the port makes it public because the typed
  /// layer lives in another crate.
  ///
  /// The guardian is created directly below the root guardian, without a
  /// deployment and never as a router (`ActorRefProvider.scala:565-591`).
  /// Its own children are the system's top-level actors, so
  /// [`actor_of`](Self::actor_of), [`actor_of_named`](Self::actor_of_named),
  /// and [`try_actor_of`](Self::try_actor_of) refuse a top-level actor
  /// created from outside with
  /// [`UnsupportedOperationError`](crate::kernel::actor::error::UnsupportedOperationError).
  /// The system ends once the guardian has stopped, whether it stopped
  /// itself, failed (the root guardian stops it on any failure), or was
  /// stopped by [`terminate`](Self::terminate). The
  /// [`GuardianSupervisorStrategy`](crate::kernel::actor::supervision::GuardianSupervisorStrategy)
  /// of `setup` is not used: the guardian supervises its children itself.
  ///
  /// The guardian starts before the loggers and the extensions
  /// (`ActorRefProvider.scala:620-627`). On a dispatcher with threads it can
  /// run before this returns, and the start can fail if it stops at once. On a
  /// system that its callers drive, it first runs after this has returned.
  ///
  /// # Panics
  ///
  /// Panics as [`with_setup`](Self::with_setup) does.
  pub fn with_guardian(name: &str, boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup, guardian: Props) -> Self {
    Self::try_with_guardian_init(name, Some(boundary), setup, guardian, |_| Ok(()))
      .unwrap_or_else(|error| panic!("the actor system failed to start: {error}"))
  }

  /// Creates a system with `guardian` and runs `after_library_extensions` as
  /// the last part of its start. If that fails, the system ends, and the
  /// guardian with it.
  ///
  /// Without a `boundary` the system starts on the runtime that
  /// [`create_with_setup`](Self::create_with_setup) finds.
  ///
  /// # Errors
  ///
  /// Returns the failure of an extension or of `after_library_extensions`, and
  /// every failure that [`try_with_setup`](Self::try_with_setup) returns, such as
  /// a missing clock.
  #[doc(hidden)]
  pub fn try_with_guardian_init(
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    guardian: Props,
    after_library_extensions: impl FnOnce(&mut Self) -> Result<(), ExtensionError>,
  ) -> Result<Self, ExtensionError> {
    let system = Self::try_start(name, boundary, setup, Some(guardian))
      .map_err(|error| ExtensionError::system_not_started(&error))?
      .try_with_library_extensions(after_library_extensions)?;
    Executor::lend(&system.executor, |executor| executor.offer_user_guardian());
    Ok(system)
  }

  /// Returns the handle of the `/user` guardian, which supervises the
  /// top-level actors.
  ///
  /// Mirrors `ExtendedActorSystem.guardian` (`ActorSystem.scala:764`). For
  /// a system created by [`with_guardian`](Self::with_guardian), this is the
  /// guardian it was given. The handle is installed before startup returns.
  pub fn guardian(&self) -> ActorRef {
    self.executor.user_guardian().clone()
  }

  /// Returns the handle of the `/system` guardian, which supervises the
  /// actors [`system_actor_of`](Self::system_actor_of) creates.
  ///
  /// Mirrors `ExtendedActorSystem.systemGuardian` (`ActorSystem.scala:769`).
  pub fn system_guardian(&self) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.system_guardian_handle())
  }

  /// Starts a named actor below `/system` and returns a handle to it.
  ///
  /// Mirrors `ExtendedActorSystem.systemActorOf(props, name)`
  /// (`ActorSystem.scala:778`, `:941-942`), which attaches a child to the
  /// system guardian. Libraries and the typed layer use it for the actors
  /// they own, such as a test probe or a receptionist; applications use
  /// [`actor_of`](Self::actor_of). The actor ends after every actor below
  /// `/user` when the system terminates, and the system guardian supervises
  /// it with the default strategy.
  ///
  /// The name is taken as in [`actor_of_named`](Self::actor_of_named):
  /// `None` stands for Pekko's `null` name and is refused.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`]
  /// when the name is invalid or taken below `/system`, once the system
  /// guardian has begun to stop or the system has terminated, or when the
  /// configuration is refused. While `/system` waits for its termination
  /// hooks it still takes actors, as Pekko's system guardian does until it
  /// stops itself.
  pub fn system_actor_of<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError> {
    match name.into_option() {
      | Some(name) => Executor::lend(&self.executor, |executor| executor.try_spawn_system_actor(props, name)),
      | None => Err(InvalidActorNameError::null_name().into()),
    }
  }
}
