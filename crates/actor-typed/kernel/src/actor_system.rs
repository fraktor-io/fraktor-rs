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

//! The actor system of typed actors.

mod actor_system_view;
mod restart_stash_capacity;
mod settings;

pub use actor_system_view::ActorSystemView;
pub use restart_stash_capacity::RestartStashCapacity;
pub use settings::Settings;

use alloc::{boxed::Box, sync::Arc, vec};
use core::{any::Any, convert::Infallible, error::Error};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
#[cfg(feature = "blocking-api")]
use fraktor_actor_kernel::kernel::actor::actor_system::blocking::TerminationWaitError;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown;
use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem as ClassicActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageError;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::serialization::setup::SerializationSetup;
use fraktor_actor_kernel::kernel::serialization::setup::SerializerDetails;
use fraktor_actor_kernel::kernel::serialization::Serializer;
use fraktor_actor_kernel::kernel::sync::Arc as KernelArc;
use fraktor_actor_port::thread::ThreadFactory;

use crate::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorSystemOps, ClassicSchedulerOps, PropsAdapter},
  behavior::Behavior,
  eventstream::{EventStream, EventStreamCommand},
  extension::{ExtensionId, ExtensionSetup, TypedExtension, TypedExtensionId, TypedExtensionsSetup},
  internal::{
    adapter::{actor::ActorAdapter, guardian::GuardianStart, logger::SystemActorLogger},
    receptionist::ServiceKeySerializer,
    MiscMessageSerializer,
  },
  logging::ActorLogger,
  props::Props,
  receptionist::{Receptionist, ReceptionistCommand, ServiceKey, ServiceKeyId},
  scheduler::Scheduler,
};

/// A typed actor system built around a typed guardian or adapted from a
/// classic actor system.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorSystem` as
/// `ActorSystemAdapter` implements it: a kernel system created around the
/// guardian, which is the actor the system's own reference sends to. The
/// system ends once the guardian stops. A guardian that stops on a message or on
/// a signal ends it like [`terminate`](Self::terminate) does, with the
/// coordinated shutdown.
pub struct ActorSystem<T: 'static> {
  classic: ClassicActorSystem,
  guardian: ActorRef<T>,
  scheduler: Arc<dyn Scheduler>,
  logger: Arc<dyn ActorLogger + Send + Sync>,
}

impl<T: Send + 'static> ActorSystem<T> {
  /// Creates a system named `name`, on `boundary`, whose user guardian runs
  /// `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name)`.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not a valid system name, or when `guardian_behavior`
  /// cannot start: it is `same` or `unhandled`, or it has already stopped
  /// (`ActorSystem.scala:305-306`). Also panics when the kernel cannot start the
  /// system, such as when the platform refuses the thread of the scheduler, as
  /// Pekko's constructor throws.
  pub fn new(guardian_behavior: Behavior<T>, name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::with_setup(guardian_behavior, name, boundary, ActorSystemSetup::empty())
  }

  /// Creates a system named `name`, on `boundary`, configured by `setup`,
  /// whose user guardian runs `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name, setup)`
  /// (`ActorSystem.scala:247-253`). The port has no HOCON configuration: the
  /// typed setups of `setup` stand for the original's `Config`, so this also
  /// covers `ActorSystem(guardianBehavior, name, config)`.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not a valid system name, or when `guardian_behavior`
  /// cannot start: it is `same` or `unhandled`, or it has already stopped
  /// (`ActorSystem.scala:305-306`). Also panics when the kernel cannot start the
  /// system, such as when the platform refuses the thread of the scheduler or
  /// the system has no clock, as Pekko's constructor throws.
  pub fn with_setup(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
  ) -> Self {
    Self::with_setup_and_props(guardian_behavior, name, boundary, setup, Props::empty())
  }

  /// Creates a system named `name`, on `boundary`, whose user guardian runs
  /// `guardian_behavior` as `guardian_props` choose, such as on the mailbox
  /// of a [`MailboxSelector`](crate::props::MailboxSelector).
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name, config, guardianProps)`
  /// (`ActorSystem.scala:240-241`).
  ///
  /// The behavior starts with a message that follows the start of the system,
  /// and this message needs a place in the mailbox. On a system that its
  /// callers drive, nothing empties the mailbox before that. If the
  /// extensions have filled a bounded one, the behavior never starts.
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does, or when the kernel refuses the
  /// guardian's props, such as a mailbox that is not configured, as Pekko's
  /// constructor throws.
  pub fn with_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    guardian_props: impl Into<Props>,
  ) -> Self {
    Self::with_setup_and_props(guardian_behavior, name, boundary, ActorSystemSetup::empty(), guardian_props)
  }

  /// Creates a system named `name`, on `boundary`, configured by `setup`,
  /// whose user guardian runs `guardian_behavior` as `guardian_props`
  /// choose.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name, setup, guardianProps)`
  /// (`ActorSystem.scala:247-253`). What [`with_props`](Self::with_props)
  /// says about a bounded mailbox holds here too.
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does, or when the kernel refuses the
  /// guardian's props, as Pekko's constructor throws.
  pub fn with_setup_and_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
    guardian_props: impl Into<Props>,
  ) -> Self {
    Self::start_with_setup_and_props(guardian_behavior, name, Some(boundary), setup, guardian_props)
      .unwrap_or_else(|error| panic!("the actor system failed to start: {error}"))
  }

  /// Fallible counterpart of [`with_setup`](Self::with_setup) returning [`ExtensionError`] on failure.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] when an extension cannot be created, or when
  /// the kernel cannot start the system, such as when it has no monotonic clock.
  /// Returns it as well when `setup` brings a
  /// [runtime](fraktor_actor_kernel::kernel::actor::setup::Setup::runtime_source) next
  /// to `boundary`.
  /// The error of a [`ReceptionistSetup`](crate::receptionist::ReceptionistSetup)
  /// comes back as its factory returned it.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not a valid system name, or when `guardian_behavior`
  /// cannot start.
  pub fn try_with_setup(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
  ) -> Result<Self, ExtensionError> {
    Self::start_with_setup_and_props(guardian_behavior, name, Some(boundary), setup, Props::empty())
      .map_err(Self::extension_failure)
  }

  /// Creates a system named `name` without a setup, on the runtime linked into the
  /// binary as its default, whose user guardian runs `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem.create(guardianBehavior, name)`
  /// (`ActorSystem.scala:265-266`).
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] as [`create_with_setup`](Self::create_with_setup) does.
  pub fn create(guardian_behavior: Behavior<T>, name: &str) -> Result<Self, ExtensionError> {
    Self::create_with_setup(guardian_behavior, name, ActorSystemSetup::empty())
  }

  /// Creates a system named `name` from `setup`, on the runtime that a setup in it
  /// brings, whose user guardian runs `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name, setup)`
  /// (`ActorSystem.scala:247-253`). `setup` is a set of setups or a single one. A set
  /// that brings no [runtime](fraktor_actor_kernel::kernel::actor::setup::Setup::runtime_source)
  /// starts the system on the runtime linked into the binary as its default.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] when `guardian_behavior` cannot start, because it is
  /// `same` or `unhandled` or has already stopped, or when `name` is not a valid
  /// system name (`ActorSystem.scala:305-306`). The runtime is asked for nothing
  /// then. Returns it as well when there is no runtime to start on, or more than one
  /// default, when the runtime refuses, and in every case in which
  /// [`try_with_setup`](Self::try_with_setup) does.
  pub fn create_with_setup(
    guardian_behavior: Behavior<T>,
    name: &str,
    setup: impl Into<ActorSystemSetup>,
  ) -> Result<Self, ExtensionError> {
    Self::create_with_setup_and_props(guardian_behavior, name, setup, Props::empty())
  }

  /// Creates a system as [`create_with_setup`](Self::create_with_setup) does,
  /// whose user guardian runs as `guardian_props` choose.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name, setup, guardianProps)`
  /// (`ActorSystem.scala:247-253`). What [`with_props`](Self::with_props)
  /// says about a bounded mailbox holds here too.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] as [`create_with_setup`](Self::create_with_setup) does.
  ///
  /// # Panics
  ///
  /// Panics when the kernel refuses the guardian's props, such as a mailbox that is
  /// not configured.
  pub fn create_with_setup_and_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    setup: impl Into<ActorSystemSetup>,
    guardian_props: impl Into<Props>,
  ) -> Result<Self, ExtensionError> {
    if let Some(refusal) = guardian_behavior.initial_refusal() {
      return Err(ExtensionError::new("InvalidGuardianBehavior", refusal));
    }
    Self::start_with_setup_and_props(guardian_behavior, name, None, setup.into(), guardian_props)
      .map_err(Self::extension_failure)
  }

  /// Creates a system as [`create_with_setup`](Self::create_with_setup) does.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] in the same cases.
  pub fn try_create_with_setup(
    guardian_behavior: Behavior<T>,
    name: &str,
    setup: impl Into<ActorSystemSetup>,
  ) -> Result<Self, ExtensionError> {
    Self::create_with_setup(guardian_behavior, name, setup)
  }

  /// Returns the error of an extension as its factory returned it, and any other as
  /// it is.
  fn extension_failure(error: ExtensionError) -> ExtensionError {
    error.source().and_then(<dyn Error>::downcast_ref::<ExtensionError>).cloned().unwrap_or(error)
  }

  fn start_with_setup_and_props(
    guardian_behavior: Behavior<T>,
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    guardian_props: impl Into<Props>,
  ) -> Result<Self, ExtensionError> {
    let setup = Receptionist::preparation().prepend_to(setup);
    let setup = Self::typed_serialization_setup().prepend_to(setup);
    if let Some(refusal) = guardian_behavior.initial_refusal() {
      panic!("{refusal}");
    }
    let guardian = ActorAdapter::guardian_props(guardian_behavior, &guardian_props.into());
    let classic = ClassicActorSystem::try_with_guardian_init(name, boundary, setup, guardian, |classic| {
      let untyped = classic.to_typed()?;
      if let Some(ext_setup) = untyped.settings().setup().get::<TypedExtensionsSetup>() {
        ext_setup.load_into(&untyped)?;
      }
      Ok(())
    })?;
    let system = Self::from_classic(classic);
    system.guardian.unsafe_upcast().tell(GuardianStart);
    Ok(system)
  }

  fn typed_serialization_setup() -> SerializationSetup {
    SerializationSetup::new(|cx| {
      let misc_id = cx.identifier_from_config(MiscMessageSerializer::NAME).unwrap_or(MiscMessageSerializer::DEFAULT_ID);
      let service_key_id =
        cx.identifier_from_config(ServiceKeySerializer::NAME).unwrap_or(ServiceKeySerializer::DEFAULT_ID);

      let actor_ref_any = cx.types().register::<ActorRef<Box<dyn Any + Send>>>("org.apache.pekko.actor.typed.ActorRef");
      let actor_ref_nothing =
        cx.types().register::<ActorRef<Infallible>>("org.apache.pekko.actor.typed.internal.adapter.ActorRefAdapter");
      let service_key_any = cx.types().register::<ServiceKey<Box<dyn Any + Send>>>(
        "org.apache.pekko.actor.typed.internal.receptionist.DefaultServiceKey",
      );
      let service_key_id_ty =
        cx.types().register::<ServiceKeyId>("org.apache.pekko.actor.typed.receptionist.ServiceKey");

      let misc =
        KernelArc::from(Box::new(MiscMessageSerializer::new(cx.system().downgrade(), misc_id)) as Box<dyn Serializer>);
      let service_key = KernelArc::from(Box::new(ServiceKeySerializer::new(service_key_id)) as Box<dyn Serializer>);

      vec![
        SerializerDetails::new("typed-misc", misc, vec![actor_ref_any, actor_ref_nothing]),
        SerializerDetails::new("service-key", service_key, vec![service_key_any, service_key_id_ty]),
      ]
    })
  }

  pub(crate) fn from_classic(classic: ClassicActorSystem) -> Self {
    let guardian = ActorRef::from_classic(classic.guardian());
    let scheduler = classic.scheduler().to_typed();
    let logger: Arc<dyn ActorLogger + Send + Sync> = Arc::new(SystemActorLogger::from_classic(&classic));
    Self { classic, guardian, scheduler, logger }
  }

  /// Returns the typed adapter of `system`, and creates it on the first call.
  ///
  /// Mirrors `ActorSystemAdapter.apply` (`ActorSystemAdapter.scala:145-159`), which
  /// `toTyped` and the context of an actor share.
  pub(crate) fn adapter_of(system: &WeakActorSystem) -> Result<Arc<ActorSystem<Infallible>>, ExtensionError> {
    system.cached_adapter(ActorSystem::from_classic)
  }

  /// Sends `message` to the user guardian.
  ///
  /// Mirrors `ActorSystem.tell`: the system is the reference of its guardian.
  pub fn tell(&self, message: T) {
    self.guardian.tell(message);
  }

  /// Sends the message in `message` to the user guardian, or refuses `None`
  /// before delivery.
  ///
  /// Mirrors the `null` guard of `ActorSystemAdapter.tell`
  /// (`ActorSystemAdapter.scala:70-73`), with `None` in place of Pekko's
  /// `null`.
  ///
  /// # Errors
  ///
  /// Returns [`InvalidMessageError::null_message`] when `message` is
  /// `None`, and sends nothing.
  pub fn try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageError> {
    self.guardian.try_tell(message)
  }

  /// Returns the reference of the user guardian.
  pub fn guardian(&self) -> &ActorRef<T> {
    &self.guardian
  }

  /// Returns the path of the user guardian.
  ///
  /// Mirrors `ActorSystem.path`.
  pub fn path(&self) -> &ActorPath {
    self.guardian.path()
  }

  /// Returns the name of the system.
  pub fn name(&self) -> &str {
    self.classic.name()
  }

  /// Returns the root address of the system.
  ///
  /// Mirrors `ActorSystem.address`.
  pub fn address(&self) -> &Address {
    self.guardian.path().root().address()
  }

  /// Returns the settings the system was created with.
  ///
  /// Mirrors `ActorSystem.settings` (`ActorSystem.scala:57`), which
  /// `ActorSystemAdapter` builds as `new Settings(classicSystem.settings)`:
  /// their text replaces the name of the user the shard boundary reports
  /// with `<username>`.
  pub fn settings(&self) -> Settings {
    Settings::new(self.classic.settings())
  }

  /// Returns how many whole seconds the system has been up.
  ///
  /// Mirrors `ActorSystem.uptime` (`ActorSystem.scala:80`), which is the
  /// classic system's.
  pub fn uptime(&self) -> u64 {
    self.classic.uptime()
  }

  /// Returns the factory of the system's threads.
  ///
  /// Mirrors `ActorSystem.threadFactory` (`ActorSystem.scala:85`), which is
  /// the classic system's. On a platform without threads, such as a bare-metal
  /// target, every start is refused.
  pub fn thread_factory(&self) -> Arc<dyn ThreadFactory> {
    self.classic.thread_factory()
  }

  /// Returns the typed view of this system's scheduler.
  ///
  /// Mirrors `ActorSystem.scheduler`. Each call returns a handle to the same view.
  pub fn scheduler(&self) -> Arc<dyn Scheduler> {
    Arc::clone(&self.scheduler)
  }

  /// Returns the executor of the system's default dispatcher.
  ///
  /// Mirrors `ActorSystem.executionContext` (`ActorSystem.scala:111`),
  /// which is `classicSystem.dispatcher`. On a boundary with threads, tasks
  /// run on the default dispatcher's executor without blocking the caller,
  /// task panics are caught and reported as `Error` events with log source
  /// `TaskInvocation`, and explicit `report_failure` calls use
  /// `org.apache.pekko.dispatch.Dispatcher`. On a `no_std` boundary without
  /// threads, tasks run inline while still reporting caught panics.
  pub fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.classic.execution_context()
  }

  /// Returns the actor that registers and discovers services in this system.
  ///
  /// Mirrors `ActorSystem.receptionist`. A
  /// [`ReceptionistSetup`](crate::receptionist::ReceptionistSetup) in the setup of
  /// the system replaces it.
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
  /// Panics when the kernel cannot create the receptionist, when the factory of
  /// a [`ReceptionistSetup`](crate::receptionist::ReceptionistSetup) fails, or when
  /// another caller is starting it on a host that cannot wait for the result.
  pub fn receptionist(&self) -> ActorRef<ReceptionistCommand> {
    Receptionist::get(self).actor_ref().clone()
  }

  /// Returns the main event stream of this system, used for example for
  /// logging, which accepts [`EventStreamCommand`]s.
  ///
  /// Mirrors `ActorSystem.eventStream`, whose actor `EventStreamExtension`
  /// starts on the first access.
  ///
  /// # Panics
  ///
  /// Panics when the kernel cannot start the event stream's actor.
  pub fn event_stream(&self) -> ActorRef<EventStreamCommand> {
    EventStream::get(self).actor_ref().clone()
  }

  /// Starts an actor below `/system` named `name` that runs `behavior`.
  ///
  /// Mirrors `ActorSystem.systemActorOf`, which libraries and the test kit
  /// use for the actors they own, such as a test probe. The default typed
  /// supervision logs a failure and stops the actor.
  ///
  /// Use [`Behaviors::supervise`](crate::behavior::Behaviors::supervise) with
  /// [`SupervisorStrategy::restart`](crate::behavior::SupervisorStrategy::restart) to
  /// opt into restart. Typed restart stops children by default. To keep the
  /// child references that survived a classic guardian restart, set
  /// [`with_stop_children(false)`](crate::behavior::RestartSupervisorStrategy::with_stop_children).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the kernel refuses the actor, as
  /// Pekko throws: the name is invalid or taken, or the system is stopping.
  pub fn system_actor_of<U: Send + 'static>(
    &self,
    behavior: Behavior<U>,
    name: &str,
  ) -> Result<ActorRef<U>, ActorCreationError> {
    let system = self.classic.downgrade();
    let actor = system.system_actor_of(PropsAdapter::system_actor_props(behavior), name)?;
    Ok(ActorRef::from_classic(actor))
  }

  /// Asks the system to terminate, and returns the future that completes
  /// once it has.
  ///
  /// Mirrors `ActorSystem.terminate`.
  pub fn terminate(&self) -> TerminationFuture {
    self.classic.terminate()
  }

  /// Returns the future that completes once the system has terminated.
  ///
  /// Mirrors `ActorSystem.whenTerminated`. It fails as the future of the classic
  /// system does, when a log handler panics at the report of a termination
  /// callback or of the scheduler (`ActorSystemAdapter.scala:121-122`).
  pub fn when_terminated(&self) -> TerminationFuture {
    self.classic.when_terminated()
  }

  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorSystem.close`: `terminate()`, and then a wait of at most
  /// `pekko.coordinated-shutdown.close-actor-system-timeout` for
  /// `whenTerminated`. The wait drives the system itself, one message at a
  /// time, until the end is complete, the stops of actors on other
  /// dispatchers included, or the limit passes, as the kernel's
  /// `ActorSystem::close` does. As in the original, the limit starts once
  /// `terminate()` has returned. It is read from the
  /// `CoordinatedShutdownSettings` of the system's setup, 60 seconds by
  /// default. Once it returns `Ok`, [`when_terminated`](Self::when_terminated)
  /// has completed.
  ///
  /// The limit is checked between steps. An actor whose dispatcher runs its
  /// tasks on the calling thread, such as one of a boundary without a
  /// dispatcher executor, runs its `PostStop` on the caller of `close`, so a
  /// `PostStop` that blocks there holds `close` past the limit
  /// (`docs/pekko-differences/583-typed-close-no-blocking.yaml`).
  ///
  /// Only with the `blocking-api` feature: a host that cannot block the
  /// caller has no `close`, and its caller drives the system after
  /// [`terminate`](Self::terminate) until `when_terminated` completes.
  ///
  /// # Errors
  ///
  /// Returns [`TerminationWaitError::WaitTimedOut`] when the system has not
  /// ended within the limit, where the original throws `TimeoutException`, and
  /// [`TerminationWaitError::Failed`] when its end failed.
  #[cfg(feature = "blocking-api")]
  pub fn close(&mut self) -> Result<(), TerminationWaitError> {
    self.classic.close()
  }

  /// Returns the dead-letters reference typed for `U`.
  ///
  /// Mirrors `ActorSystem.deadLetters`.
  pub fn dead_letters<U: Send + 'static>(&self) -> ActorRef<U> {
    let dead = self.classic.dead_letters();
    ActorRef::from_classic(dead)
  }

  /// Returns an actor reference that ignores all incoming messages.
  ///
  /// Mirrors `ActorSystem.ignoreRef` (`ActorSystem.scala:179`,
  /// `ActorSystemAdapter.scala:93-94`). Every call returns a reference backed
  /// by the same singleton ignore reference regardless of the message type `U`.
  #[must_use]
  pub fn ignore_ref<U: 'static>(&self) -> ActorRef<U> {
    ActorRef::ignore()
  }

  /// Returns a system-level [`ActorLogger`] that publishes to this system's
  /// event stream.
  ///
  /// Mirrors `ActorSystem.log` (`ActorSystem.scala:145`,
  /// `ActorSystemAdapter.scala:62`).
  #[must_use]
  pub fn log(&self) -> Arc<dyn ActorLogger + Send + Sync> {
    Arc::clone(&self.logger)
  }

  /// Registers `id` and returns its shared extension instance (`Extensions.registerExtension`).
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] of the factory that creates the extension, and
  /// returns the same error on every later call for `id`. A factory that panicked
  /// leaves an `ExtensionCreationPanicked` error. Returns an `ExtensionInProgress`
  /// error when the extension is still being created and the caller is its creator
  /// or cannot wait for it, and the error of the typed view of this system when that
  /// view could not be created.
  pub fn register_extension<E: ExtensionId>(&self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let untyped = self.classic.to_typed()?;
    let registered = self.classic.downgrade().register_typed_extension_with(&TypedExtensionId::of(id), |_| {
      // An `ExtensionSetup` comes first (`ExtensionsImpl.scala:97-103`).
      let created = match untyped.settings().setup().get::<ExtensionSetup<E>>() {
        | Some(setup) if setup.ext_id_key() == id.key() => setup.create_extension(&untyped),
        | _ => id.create_extension(&untyped),
      };
      created.map(TypedExtension::new)
    })?;
    Ok(registered.instance())
  }

  /// Looks up a previously registered extension without creating it (`Extensions.extension`).
  ///
  /// # Errors
  ///
  /// Returns an `ExtensionNotRegistered` error when `id` is not registered, the
  /// kept [`ExtensionError`] when the creation of the extension failed, and an
  /// `ExtensionInProgress` error when the extension is still being created and the
  /// caller is its creator or cannot wait for it.
  pub fn extension<E: ExtensionId>(&self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let registered = self.classic.downgrade().typed_extension(&TypedExtensionId::of(id))?;
    Ok(registered.instance())
  }

  /// Returns whether `id` is registered on this system (`Extensions.hasExtension`).
  #[must_use]
  pub fn has_extension<E: ExtensionId>(&self, id: &E) -> bool {
    self.extension(id).is_ok()
  }

  /// Returns the kernel system behind this one.
  ///
  /// Mirrors `ActorSystemAdapter.toClassic`.
  pub fn classic(&self) -> &ClassicActorSystem {
    &self.classic
  }

  /// Drives the underlying kernel system until no pending deliveries remain.
  ///
  /// # Panics
  ///
  /// Panics on a system whose runtime
  /// [runs it](fraktor_actor_kernel::kernel::runtime_setup::PreparedBoundary::running_itself).
  #[track_caller]
  pub fn run_until_idle(&mut self) {
    self.classic.run_until_idle();
  }
}
impl<T: 'static> ClassicActorSystemProvider for ActorSystem<T> {
  /// Returns the kernel system this typed system was created around.
  ///
  /// Mirrors `ActorSystemAdapter.classicSystem`, which answers the adapted
  /// classic system.
  fn classic_system(&self) -> &ClassicActorSystem {
    &self.classic
  }

  fn classic_system_mut(&mut self) -> &mut ClassicActorSystem {
    &mut self.classic
  }
}

impl<T: Send + 'static> ActorSystemView for ActorSystem<T> {
  fn name(&self) -> &str {
    self.name()
  }

  fn settings(&self) -> Settings {
    self.settings()
  }

  fn address(&self) -> &Address {
    self.address()
  }

  fn path(&self) -> &ActorPath {
    self.path()
  }

  fn is_terminated(&self) -> bool {
    self.when_terminated().is_completed()
  }

  fn receptionist(&self) -> ActorRef<ReceptionistCommand> {
    self.receptionist()
  }

  fn event_stream(&self) -> ActorRef<EventStreamCommand> {
    self.event_stream()
  }

  fn coordinated_shutdown(&self) -> Option<KernelArc<CoordinatedShutdown>> {
    CoordinatedShutdown::try_get(self).ok()
  }
}
