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

//! The receptionist extension and the constructors for its commands.

use alloc::{string::ToString, sync::Arc};
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem as ClassicActorSystem, WeakActorSystem},
    extension::{Extension, ExtensionError, ExtensionPreparation},
    ClassicActorSystemProvider,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
};

use crate::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::{classic::ClassicActorSystemOps, PropsAdapter},
  extension::TypedExtensionRegistry,
  internal::{adapter::classic::ClassicRef, receptionist::LocalReceptionist},
  props::Props,
  receptionist::{
    id::ReceptionistId, CommandKind, Deregistered, Listing, ReceptionistCommand, ReceptionistSetup, Registered,
    ServiceKey,
  },
};

/// System extension that provides the entry point for publishing and
/// discovering actors by service key.
///
/// Mirrors Pekko's `Receptionist` and its command factories.
pub struct Receptionist {
  actor: ActorRef<ReceptionistCommand>,
}

impl Extension for Receptionist {}

impl Receptionist {
  /// Creates a receptionist whose commands go to `actor`.
  ///
  /// Mirrors a subclass of Pekko's abstract `Receptionist`, which has to supply
  /// `ref` alone (`Receptionist.scala:32-34`). A system uses it when a
  /// [`ReceptionistSetup`] returns it.
  #[must_use]
  pub const fn new(actor: ActorRef<ReceptionistCommand>) -> Self {
    Self { actor }
  }

  /// Returns the receptionist extension of the given system.
  ///
  /// It is the one that the [`ReceptionistSetup`] of the system makes, or the
  /// local receptionist without such a setup.
  ///
  /// A system built by the typed constructors prepares its receptionist
  /// while it starts, so every access shares it. A classic system that did
  /// not select [`Receptionist::preparation`] starts its receptionist on the
  /// first access. A concurrent first access waits for that start when the
  /// execution host can wait for it; on a host whose
  /// `ExecutionHost::new_completion_signal` returns `None`, a caller that
  /// meets the start in progress panics instead (the earlier caller succeeds
  /// and later accesses share its receptionist). To avoid it, select
  /// [`Receptionist::preparation`] in the classic system's setup, or access
  /// the receptionist once before sharing the system.
  ///
  /// # Panics
  ///
  /// Panics when the system cannot start its receptionist, when the factory of
  /// its [`ReceptionistSetup`] fails, or when another caller is starting it on a
  /// host that cannot wait for the result.
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    let classic = system.classic_system();
    Self::shared(&classic.downgrade(), || classic.to_typed())
  }

  /// Returns the receptionist of the system of an actor, which holds no handle
  /// that could create the typed view of its system.
  ///
  /// A [`ReceptionistSetup`] needs that view. Without it, this panics before the
  /// creation begins, so that an access after the conversion still succeeds.
  pub(crate) fn for_system(system: &WeakActorSystem) -> Arc<Self> {
    let typed_system = || {
      TypedExtensionRegistry::try_for_weak(system)?.typed_system().ok_or_else(|| {
        ExtensionError::new(
          "TypedSystemNotCreated",
          "convert the system with `to_typed` before its actors use a `ReceptionistSetup`",
        )
      })
    };
    if Self::replacement(system).is_some() {
      typed_system().map(drop).unwrap_or_else(|error| panic!("{error}"));
    }
    Self::shared(system, typed_system)
  }

  fn shared(
    system: &WeakActorSystem,
    typed_system: impl FnOnce() -> Result<Arc<ActorSystem<Infallible>>, ExtensionError>,
  ) -> Arc<Self> {
    system
      .register_typed_extension_with(&ReceptionistId, |system| Self::create(system, typed_system))
      .unwrap_or_else(|error| panic!("{error}"))
  }

  fn replacement(system: &WeakActorSystem) -> Option<ReceptionistSetup> {
    system.read_setup(|setup| setup.get::<ReceptionistSetup>().cloned()).flatten()
  }

  /// Returns the setup that makes a system create its typed adapter and start
  /// its receptionist while it starts, as the typed constructors do.
  ///
  /// A classic system that will be adapted with `to_typed` on an execution
  /// host that cannot wait selects it, so that concurrent first conversions
  /// and accesses share the adapter and the receptionist. Join it with the
  /// system's other preparations through [`ExtensionPreparation::prepend_to`]
  /// or [`ExtensionPreparation::then`]; the receptionist is prepared once.
  #[must_use]
  pub fn preparation() -> ExtensionPreparation {
    ExtensionPreparation::new::<ReceptionistId>(Self::prepare)
  }

  /// Creates the typed adapter and starts the receptionist of a system whose
  /// typed use is fixed at its creation, before its loggers, library extensions
  /// and user guardian.
  ///
  /// Mirrors `LoadTypedExtensions` (`ActorSystemAdapter.scala:180-182`), which
  /// Pekko lists in `pekko.library-extensions` (actor-typed
  /// `reference.conf:36`): it creates the adapter and then loads the typed
  /// extensions, of which the receptionist is one (`reference.conf:21`).
  pub(crate) fn prepare(system: &ClassicActorSystem) -> Result<(), ExtensionError> {
    let typed_system = system.to_typed()?;
    let create = |system: &WeakActorSystem| Self::create(system, || Ok(typed_system));
    system.downgrade().register_typed_extension_with(&ReceptionistId, create).map(drop)
  }

  /// Makes the receptionist with the [`ReceptionistSetup`] of the system, or
  /// starts the local one without it.
  ///
  /// Mirrors `createExtensionInstance` (`ExtensionsImpl.scala:99-104`), where a
  /// setup wins over the factory of the extension.
  pub(super) fn create(
    system: &WeakActorSystem,
    typed_system: impl FnOnce() -> Result<Arc<ActorSystem<Infallible>>, ExtensionError>,
  ) -> Result<Self, ExtensionError> {
    match Self::replacement(system) {
      | Some(setup) => setup.create_receptionist(&*typed_system()?),
      | None => Self::start_local(system),
    }
  }

  /// Starts the local receptionist below `/system`.
  ///
  /// Mirrors `ReceptionistImpl` (`ReceptionistImpl.scala:46-49`), whose
  /// `internalSystemActorOf` goes through `PropsAdapter`
  /// (`scaladsl/adapter/PropsAdapter.scala:32-36`). The adapter applies stop
  /// supervision and keeps the deployment on the internal dispatcher.
  fn start_local(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let deploy = Props::empty().with_dispatcher_from_config(INTERNAL_DISPATCHER_ID);
    let props = PropsAdapter::props(LocalReceptionist::behavior(), &deploy);
    let actor = system
      .system_actor_of(props, "localReceptionist")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self::new(ActorRef::new(Arc::new(ClassicRef::new(actor)))))
  }

  /// Returns the actor that handles this system's receptionist commands.
  pub fn actor_ref(&self) -> &ActorRef<ReceptionistCommand> {
    &self.actor
  }

  /// Associates the service actor with the given key until it is
  /// deregistered or terminates.
  pub fn register<T: Send + 'static>(key: &ServiceKey<T>, instance: ActorRef<T>) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Register(Registered::new(key, instance), None))
  }

  /// Registers a service and sends a registration acknowledgment.
  pub fn register_with_reply<T: Send + 'static>(
    key: &ServiceKey<T>,
    instance: ActorRef<T>,
    reply_to: ActorRef<Registered>,
  ) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Register(Registered::new(key, instance), Some(reply_to)))
  }

  /// Withdraws the service actor's registration for the given key.
  pub fn deregister<T: Send + 'static>(key: &ServiceKey<T>, instance: ActorRef<T>) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Deregister(Deregistered::new(key, instance), None))
  }

  /// Withdraws the registration and acknowledges it if the actor has a
  /// registration in this receptionist.
  pub fn deregister_with_reply<T: Send + 'static>(
    key: &ServiceKey<T>,
    instance: ActorRef<T>,
    reply_to: ActorRef<Deregistered>,
  ) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Deregister(Deregistered::new(key, instance), Some(reply_to)))
  }

  /// Requests one listing of the current service instances for this key.
  pub fn find<T>(key: &ServiceKey<T>, reply_to: ActorRef<Listing>) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Find(key.identity().clone(), reply_to))
  }

  /// Requests an initial listing followed by updates for the given key
  /// until the subscriber terminates.
  pub fn subscribe<T>(key: &ServiceKey<T>, subscriber: ActorRef<Listing>) -> ReceptionistCommand {
    ReceptionistCommand(CommandKind::Subscribe(key.identity().clone(), subscriber))
  }
}
