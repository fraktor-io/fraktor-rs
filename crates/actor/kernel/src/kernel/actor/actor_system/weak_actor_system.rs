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
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A handle to an actor system that does not keep it alive.

use alloc::string::String;
use core::any::{self, Any};
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::actor_name_arg::ActorNameArg;
use crate::kernel::actor::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownId,
};
use crate::kernel::actor::actor_system::{termination::TerminationFuture, RejectedExecutionError};
use crate::kernel::actor::dead_letter::DeadLetterSuppression;
#[cfg(feature = "test-support")]
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::actor::error::{ActorCreationError, ConfigurationError, FunctionRefError};
use crate::kernel::actor::extension::{ExtensionError, ExtensionId, ExtensionRegistrationMode};
use crate::kernel::actor::scheduler::{Scheduler, SystemScheduler, TaskExecutor};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::{ActorError, SupervisorStrategy};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::FunctionRef;
use crate::kernel::actor::Props;
use crate::kernel::executor::BoundaryGate;
use crate::kernel::executor::Executor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use fraktor_actor_kernel_domain::actor::Address;
#[cfg(feature = "test-support")]
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::error::InvalidActorNameError;
use crate::kernel::event::{EventStream, EventStreamBusWeak};
#[cfg(feature = "test-support")]
use crate::kernel::sync;
#[cfg(feature = "test-support")]
use crate::kernel::sync::LockCell;

/// How many runs of hand-driven mailboxes one call of [`WeakActorSystem::drive_until_started`] makes
/// at most. Only system work that never ends, such as a `pre_start` that starts an actor like itself,
/// reaches this limit.
const MAX_START_RUNS: usize = 16_384;

/// The outcome of registering or looking up an extension.
#[doc(hidden)]
pub type ExtensionOutcome<E> = Result<Arc<<E as ExtensionId>::Ext>, ExtensionError>;

/// A handle to an actor system that does not keep it alive.
///
/// Mirrors the way a test probe reaches the system it runs in: the probe must
/// not own the system, because the test owns it, yet the probe still creates
/// children, watches actors, and drives messages. The handle holds a `Weak`
/// back-edge, which the ownership model permits. Calling it after the system
/// is gone panics, so a probe used after its spec has been torn down fails
/// loudly instead of silently doing nothing.
///
/// The handle is `Send + Sync` from stage 1 of #234. A call takes the
/// system's execution permit for its duration, and a call made from inside
/// `receive` on the same thread reuses it, as Pekko lets an actor call its
/// system. Before stage 5, a call from another thread while the permit is
/// held panics with "already borrowed: re-entrant or concurrent use".
///
/// Once the system has been terminated, `spawn_child` and `function_ref` panic
/// with the same cause as `ActorSystem::actor_of`, because the executor owns
/// that state. Pekko's `attachChild` refuses a defunct guardian for the same
/// reason (`pekko/actor/.../dungeon/Children.scala:313-314`).
///
/// With `no_std`, a call from inside `receive` reuses the permit only when
/// the boundary names the caller's execution context
/// (`ShardBoundary::reentry_context_id`); otherwise it takes the permit
/// again and is refused in the same way (#689).
pub struct WeakActorSystem {
  name: String,
  executor: Weak<Executor>,
  boundary: Weak<dyn ShardBoundary>,
  dead_letters: Weak<ActorRef>,
  scheduler: Weak<SystemScheduler>,
  default_task_executor: Weak<dyn TaskExecutor>,
}

impl WeakActorSystem {
  pub(crate) fn new(
    name: String,
    executor: Weak<Executor>,
    boundary: Weak<dyn ShardBoundary>,
    dead_letters: Weak<ActorRef>,
    scheduler: Weak<SystemScheduler>,
    default_task_executor: Weak<dyn TaskExecutor>,
  ) -> Self {
    Self { name, executor, boundary, dead_letters, scheduler, default_task_executor }
  }

  pub(super) fn same_system(&self, other: &Self) -> bool {
    Weak::ptr_eq(&self.executor, &other.executor)
  }

  /// Returns the random uid the system drew when it started.
  ///
  /// Mirrors `ActorSystem.uid` (`provider.systemUid`), which Pekko marks
  /// internal; the port makes it public so that a logger in another crate can
  /// put it in its output as `Slf4jLogger` puts `pekkoUid`.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn uid(&self) -> i64 {
    self.upgrade().system_uid()
  }

  /// Calls `read` with the setup the system was created with, or returns `None` when the
  /// [`ActorSystem`](crate::kernel::actor::actor_system::ActorSystem) has been
  /// dropped.
  ///
  /// Mirrors `ActorSystem.settings.setup`, which an actor reads through
  /// `context.system`.
  ///
  /// # Panics
  ///
  /// Panics when nothing of the system is left.
  pub fn read_setup<R>(&self, read: impl FnOnce(&ActorSystemSetup) -> R) -> Option<R> {
    self.upgrade().extension_registry().map(|extensions| read(extensions.setup()))
  }

  /// Returns `error` with the type name and the text that the system's
  /// `FailureDescriptions` give its panic payload, or `None` when they do not
  /// describe it or the system is gone.
  ///
  /// A typed supervisor logs the `getMessage` of the failure it handles
  /// (`Supervision.scala:103-107`); the payload of a panic it caught has no
  /// text until the system describes it, as the system does for the
  /// failures it logs itself.
  pub fn describe_failure(&self, error: &ActorError) -> Option<ActorError> {
    self.executor.upgrade()?.describe_failure(error)
  }

  /// Registers the payload type `T` for dead letter suppression, as
  /// [`ActorSystem::register_dead_letter_suppression`](crate::kernel::actor::actor_system::ActorSystem::register_dead_letter_suppression)
  /// does, from a handle an actor holds.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn register_dead_letter_suppression<T: Any + DeadLetterSuppression>(&self) {
    Executor::lend(&self.upgrade(), |executor| executor.register_dead_letter_suppression(any::TypeId::of::<T>()));
  }

  pub(super) fn upgrade(&self) -> Arc<Executor> {
    self.executor.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name))
  }

  /// Starts a child of `parent`, an actor or a guardian of this system.
  ///
  /// Mirrors `ActorContext.actorOf` reached through a non-owning handle.
  /// Nothing else has children, as in Pekko, so a function reference, an ask
  /// reply address and the dead letters are refused as `parent`. A
  /// named request goes through the same registry as
  /// [`ActorSystem::actor_of`](crate::kernel::actor::actor_system::ActorSystem) and a
  /// name a live child uses is refused with
  /// [`InvalidActorNameError`](crate::kernel::actor::error::InvalidActorNameError).
  ///
  /// For an actor parent, `strategy` follows the precedence documented on
  /// [`ActorContext::actor_of_with_strategy`](crate::kernel::actor::ActorContext::actor_of_with_strategy).
  /// When `parent` is the user guardian, the top-level parent's order
  /// applies with the guardian's configured strategy as the parent strategy.
  /// Below the system guardian, that order applies with the default strategy.
  /// Ordinary top-level creation through the actor system supplies no child
  /// strategy, so the user guardian alone decides that actor's failure.
  ///
  /// # Panics
  ///
  /// Panics with the text of the refusal that
  /// [`try_spawn_child`](Self::try_spawn_child) returns. The handle cannot
  /// return an error to its caller, and Pekko's `attachChild` throws.
  pub fn spawn_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> ActorRef {
    match self.try_spawn_child(parent, props, name, strategy) {
      | Ok(child) => child,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts a child of `parent`, answering with the refusal instead of
  /// throwing it.
  ///
  /// The supplied strategy has the same precedence as in [`spawn_child`](Self::spawn_child).
  ///
  /// The checks are the ones a top-level creation runs: the name, that
  /// `parent` is an actor or a guardian, that the system and the parent
  /// still take children, that the name is free, and the configuration of
  /// the recipe. A caller that can report a refusal, such as a test handle
  /// that starts a child under a supervisor it was given, uses this entry;
  /// [`spawn_child`](Self::spawn_child) is this call with the refusal thrown,
  /// as Pekko throws it.
  ///
  /// This entry and [`ActorContext::actor_of`](crate::kernel::actor::ActorContext::actor_of)
  /// run the same configuration verification, so the same recipe is
  /// judged the same way from either entry.
  ///
  /// `parent` starts the child in its own turn. That start makes the first routees
  /// of a pool, so a refused routee or a failing resizer fails `parent`, and the pool
  /// never starts.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name, the parent or its state,
  /// or the configuration is refused.
  pub fn try_spawn_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> Result<ActorRef, ActorCreationError> {
    Executor::lend(&self.upgrade(), |executor| executor.try_spawn_child_from_weak(parent, props, name, strategy))
  }

  /// Starts a named actor below `/system`, as
  /// [`ActorSystem::system_actor_of`](crate::kernel::actor::actor_system::ActorSystem::system_actor_of)
  /// does, from a handle an actor holds.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or taken below
  /// `/system`, once the system guardian has begun to stop or the system has
  /// terminated, or when the configuration is refused.
  pub fn system_actor_of<'name>(
    &self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError> {
    match name.into_option() {
      | Some(name) => Executor::lend(&self.upgrade(), |executor| executor.try_spawn_system_actor(props, name)),
      | None => Err(InvalidActorNameError::null_name().into()),
    }
  }

  /// Returns an already-registered extension from a non-owning system handle.
  ///
  /// # Errors
  ///
  /// Returns an error when the extension is not registered, its creation failed,
  /// or waiting for an in-progress creation cannot complete.
  ///
  /// # Panics
  ///
  /// Panics when the system has already been dropped.
  pub fn extension<E: ExtensionId>(&self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let executor = self.upgrade();
    let extensions = executor.extension_registry().ok_or_else(ExtensionError::not_registered)?;
    let caller = extensions.classic_caller(&executor);
    extensions.lookup_waiting(id, caller)
  }

  /// Returns an extension or creates it from a non-owning system handle.
  ///
  /// This uses the same registry as classic extension registration. The
  /// factory runs outside the registry lock and can start a system actor.
  /// A coordinated shutdown must have been created for this system.
  ///
  /// # Errors
  ///
  /// Returns the retained creation failure or an error if the wait reaches
  /// the system's extension creation timeout. A caller waits for another
  /// registration even if the execution context is unnamed. Re-entry on a
  /// known context returns an error immediately. A host without a blocking
  /// signal returns an in-progress error while the factory is still running.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone or the factory panics. In the latter
  /// case, later requests receive the retained creation failure.
  #[doc(hidden)]
  pub fn register_extension_with<E: ExtensionId>(
    &self,
    id: &E,
    create: impl FnOnce(&Self) -> Result<E::Ext, ExtensionError>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    self.register_extension_using(id, ExtensionRegistrationMode::ClassicDeadline, create)
  }

  /// Returns the typed extension, waiting for another caller to finish creating
  /// it when both execution contexts can be identified and the host can block.
  ///
  /// Unlike [`register_extension_with`](Self::register_extension_with), the
  /// wait has no deadline: it ends when the creator publishes its result.
  ///
  /// # Errors
  ///
  /// Returns a retained creation failure or an error for an in-progress
  /// registration when waiting would risk re-entry, either context is
  /// unnamed, or the host cannot wait without a deadline.
  ///
  /// # Panics
  ///
  /// Panics if the system is gone or the factory panics. A panicking factory
  /// releases the waiters, and they and later requests receive the retained
  /// creation failure.
  #[doc(hidden)]
  pub fn register_typed_extension_with<E: ExtensionId>(
    &self,
    id: &E,
    create: impl FnOnce(&Self) -> Result<E::Ext, ExtensionError>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    self.register_extension_using(id, ExtensionRegistrationMode::UntilCompletion, create)
  }

  /// Returns an extension immediately if it exists or if this caller creates
  /// it; otherwise attaches `on_complete` to receive the outcome once the
  /// in-progress creation finishes, without blocking the caller on any host.
  ///
  /// When resolved immediately, returns `Some((state, result))` without
  /// invoking `on_complete`. When deferred to an in-progress creation,
  /// returns `None` and invokes `on_complete(state, result)` outside all
  /// registry locks once creation succeeds, fails, or unwinds.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone or when this caller's `create` factory
  /// panics. In the latter case, deferred callbacks receive the retained
  /// creation failure.
  #[doc(hidden)]
  pub fn register_extension_then<E: ExtensionId, S: Send + 'static>(
    &self,
    id: &E,
    state: S,
    create: impl FnOnce(&Self) -> Result<E::Ext, ExtensionError>,
    on_complete: impl FnOnce(S, ExtensionOutcome<E>) + Send + 'static,
  ) -> Option<(S, ExtensionOutcome<E>)> {
    let executor = self.upgrade();
    let Some(extensions) = executor.extension_registry() else {
      return Some((state, Err(ExtensionError::not_registered())));
    };
    extensions.register_then::<E, S>(
      id,
      executor.effective_context_id(),
      state,
      || Self::create_extension::<E>(self, create),
      on_complete,
    )
  }

  fn register_extension_using<E: ExtensionId>(
    &self,
    id: &E,
    mode: ExtensionRegistrationMode,
    create: impl FnOnce(&Self) -> Result<E::Ext, ExtensionError>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    let executor = self.upgrade();
    let extensions = executor.extension_registry().ok_or_else(ExtensionError::not_registered)?;
    extensions
      .register_with::<E>(id, executor.effective_context_id(), mode, || Self::create_extension::<E>(self, create))
  }

  fn create_extension<E: ExtensionId>(
    &self,
    create: impl FnOnce(&Self) -> Result<E::Ext, ExtensionError>,
  ) -> Result<E::Ext, ExtensionError> {
    let value = create(self)?;
    let coordinator = (&value as &dyn Any).downcast_ref::<CoordinatedShutdown>();
    if coordinator.is_some_and(|coordinator| !coordinator.belongs_to(self)) {
      return Err(ExtensionError::new(
        "ExtensionSystemMismatch",
        "coordinated shutdown belongs to a different actor system",
      ));
    }
    Ok(value)
  }

  /// Starts an actor a test wraps, attaching `handle` to its cell.
  ///
  /// Mirrors the creation `TestActorRef` performs: `supervisor` is the
  /// parent the actor is started under, or the user guardian when it is
  /// omitted. The checks are the ones a top-level creation runs, and
  /// the strategy the child is placed under follows the supervisor, as
  /// the executor's entry documents.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name, the parent's state,
  /// or the configuration is refused.
  ///
  /// # Panics
  ///
  /// Panics when the supervisor is an actor that has not started yet.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn try_spawn_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    Executor::lend(&self.upgrade(), |executor| executor.try_spawn_test_actor(supervisor, props, name, handle))
  }

  /// Runs `target`'s behaviour once with `message`, outside its
  /// mailbox, naming `sender` as the sender.
  ///
  /// Mirrors `TestActorRef.receive`. A failure of the behaviour is
  /// returned as [`RunOutcome::Failed`] instead of reaching the
  /// supervisor.
  ///
  /// # Panics
  ///
  /// Panics when the actor has stopped or its cell is out of its mailbox.
  /// A call from the actor's own receive handler panics before running
  /// the behaviour because the handler already holds the cell.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn receive_directly(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    Executor::lend(&self.upgrade(), |executor| executor.receive_directly(target, message, sender))
  }

  /// Makes `watcher` watch `target` on the thread of the caller, as `TestActorRef.watch`
  /// does, also while `watcher` handles a message.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when `watcher` already watches `target` with a
  /// message of its own. That watch stays.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn watch_directly(&self, watcher: &ActorRef, target: &ActorRef) -> Result<(), WatchMessageMismatchError> {
    Executor::lend(&self.upgrade(), |executor| executor.watch_directly(watcher, target))
  }

  /// Makes `watcher` stop watching `target` on the thread of the caller, as
  /// `TestActorRef.unwatch` does, also while `watcher` handles a message.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn unwatch_directly(&self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.upgrade(), |executor| executor.unwatch_directly(watcher, target));
  }

  /// Reads `target`'s retained instance into its test handle while the
  /// actor waits for its parent's decision on a failure, and returns
  /// whether it did. A `false` means the read must go through a probe.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn read_failed_directly(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.read_failed_directly(target))
  }

  /// Runs one synchronous `set_state` request on `target` in a single
  /// borrow of the executor: the borrow checks that the machine has
  /// not stopped and that this call's own probe was acknowledged, runs
  /// the direct receive, and settles the result from the request's own
  /// reply slot before the borrow ends.
  #[cfg(feature = "test-support")]
  pub(crate) fn run_sync_set_state(
    &self,
    target: &ActorRef,
    ack: &portable_atomic::AtomicBool,
    message: Message,
    reply: sync::Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Option<Duration>, String> {
    Executor::lend(&self.upgrade(), |executor| executor.receive_sync_set_state(target, ack, message, reply))
  }

  /// Borrows the executor to run `set_state` on a suspended instance.
  /// Returns the untouched request when the caller needs the mailbox probe.
  #[cfg(feature = "test-support")]
  pub(crate) fn run_sync_set_state_on_suspended(
    &self,
    target: &ActorRef,
    message: Message,
    reply: sync::Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Result<Option<Duration>, String>, Message> {
    Executor::lend(&self.upgrade(), |executor| executor.receive_sync_set_state_on_suspended(target, message, reply))
  }

  /// Resolves `path` to a handle, as
  /// [`ActorSystem::resolve_actor_ref`](crate::kernel::actor::actor_system::ActorSystem::resolve_actor_ref)
  /// does, reached through a non-owning handle.
  ///
  /// A call from inside `receive` on the same thread reuses that call's
  /// permit with `std`. See the type documentation for the re-entry
  /// boundary.
  pub fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    Executor::lend(&self.upgrade(), |executor| executor.resolve_actor_ref(path))
  }

  /// Returns the default address of the system that owns `reference` when
  /// `reference` has an actor cell belonging to a different actor system.
  ///
  /// Mirrors the `ActorRefWithCell` origin-system check in Pekko's
  /// `ActorRefResolverImpl.toSerializationFormat` (`ActorRefResolver.scala:67-76`).
  /// Returns `None` when `reference` belongs to this system or has no actor
  /// cell (such as a `MinimalActorRef`, dead-letter reference, or empty
  /// reference).
  pub fn foreign_cell_origin_address(&self, reference: &ActorRef) -> Option<Address> {
    if !reference.has_cell() {
      return None;
    }
    let this_executor = self.upgrade();
    match Executor::actor_owner(reference) {
      | Some(origin) if Arc::ptr_eq(&origin, &this_executor) => None,
      | Some(origin) => Some(origin.root_address()),
      | None => Some(reference.path().root().address().clone()),
    }
  }

  /// Returns the handle that absorbs messages which no actor takes,
  /// as [`ActorSystem::dead_letters`](crate::kernel::actor::actor_system::ActorSystem::dead_letters)
  /// does, reached through a non-owning handle.
  ///
  /// The handle is an immutable value owned by the executor and was taken
  /// through a weak edge when the system was created, so this call never
  /// borrows the executor. A caller on another thread, or inside an actor,
  /// can take it while the executor is lent elsewhere; the upgrade of the
  /// executor only keeps the owned handle alive for the duration of the
  /// call, which is what makes the answer valid without a borrow.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is gone, because this handle does not keep it alive.
  pub fn dead_letters(&self) -> ActorRef {
    let _executor = self.upgrade();
    self.dead_letters.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name)).as_ref().clone()
  }

  /// Returns the system's [`EventStream`] while the system is still alive.
  pub fn event_stream(&self) -> Option<EventStream> {
    self.executor.upgrade().and_then(|executor| executor.event_stream())
  }

  /// Returns the monotonic clock backing this system's scheduler, when available.
  pub fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    self.scheduler.upgrade().and_then(|scheduler| scheduler.monotonic_clock())
  }

  /// Returns the tick duration of the system's scheduler, as the
  /// system's `SchedulerSettings` gave it.
  #[cfg(feature = "test-support")]
  pub fn scheduler_tick_duration(&self) -> Duration {
    Executor::lend(&self.upgrade(), |executor| executor.scheduler_tick_duration())
  }

  /// Returns the scheduler of the system, reached through a non-owning handle.
  ///
  /// The scheduler handle is held weakly alongside the executor, so calling
  /// this from inside an actor's `receive` or from another thread never takes
  /// the execution permit and cannot be refused as a concurrent use.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is gone, because this handle does not keep it alive.
  pub fn scheduler(&self) -> Arc<dyn Scheduler> {
    let _executor = self.upgrade();
    let scheduler = self.scheduler.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name));
    scheduler.as_scheduler_arc()
  }

  /// Returns the default task executor for scheduled tasks on this system.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is gone, because this handle does not keep it alive.
  pub fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    let _executor = self.upgrade();
    self.default_task_executor.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name))
  }

  /// Returns the execution context of the dispatcher `id` names, as
  /// [`ActorSystem::dispatcher_execution_context`](crate::kernel::actor::actor_system::ActorSystem::dispatcher_execution_context)
  /// does, from a handle an actor or an extension holds.
  ///
  /// Mirrors `context.system.dispatchers.lookup(id)` used as an `ExecutionContext`
  /// (`Dispatchers.scala:149`). The context holds the dispatcher, not the system.
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationError`] when no dispatcher of the system
  /// has the id, an alias leads nowhere, or the dispatcher has no executor to
  /// run tasks on.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn dispatcher_execution_context(&self, id: &str) -> Result<Arc<dyn TaskExecutor>, ConfigurationError> {
    Executor::lend(&self.upgrade(), |executor| executor.execution_context_of(id)).map_err(ConfigurationError::new)
  }

  /// Returns whether an executor runs the actors on the dispatcher `id`, after any alias.
  ///
  /// It is false when they run only while a caller drives the system or on the
  /// thread that sends to them. A caller may block until such an actor has done
  /// something only when this is true. Pekko needs no such question, because its
  /// dispatchers always have threads, except the calling-thread dispatcher of its
  /// test kit.
  #[doc(hidden)]
  pub fn dispatcher_has_executor(&self, id: &str) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.dispatcher_has_executor(id))
  }

  /// Returns whether `actor` has its cell, and does what the calling thread can do to give it one.
  ///
  /// An actor that is made from outside its parent has none until the parent has handled its
  /// `Supervise` (`RepointableActorRef.scala:94-136`). In Pekko another thread runs the parent. On a
  /// host without threads, or in a system that is driven by hand, only the caller can. So this runs
  /// the mailboxes of hand-driven dispatchers that hold system messages, as the start of a system does
  /// for its extensions (#2875), until `actor` has its cell or none is left. Such a run hands an actor
  /// at most one normal message. It leaves every actor that an executor runs alone.
  #[doc(hidden)]
  pub fn drive_until_started(&self, actor: &ActorRef) -> bool {
    Executor::actor_owner(actor).is_some_and(|owner| {
      Executor::lend(&owner, |executor| executor.run_system_work_until_started(actor, MAX_START_RUNS))
    })
  }

  /// Starts a handle whose shard runs `handler` for each delivered message.
  ///
  /// # Panics
  ///
  /// Panics while `/system` stops and once the system has ended, as
  /// [`ActorSystem::function_ref`](crate::kernel::actor::actor_system::ActorSystem::function_ref)
  /// does.
  pub fn function_ref<H>(&self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    Executor::lend(&self.upgrade(), |executor| executor.function_ref(name, handler))
  }

  /// Registers a function on the cell of `parent` and returns its handle, while that cell
  /// accepts registrations.
  ///
  /// Mirrors `ActorCell.addFunctionRef(f, name)` called on another actor's cell, as Pekko's
  /// stream stages do on the stream supervisor's cell (`GraphStage.scala:255-271`,
  /// `ActorRefSource.scala:73-88`): the reference lives below `parent`, its path segment
  /// carries `-{name}` when `name` is non-empty, and it ends when `parent` ends or removes it.
  /// The registration goes to the system that owns `parent`, whichever system's handle this
  /// is, and a stale `parent` of a name that was created again does not reach the new actor.
  ///
  /// # Errors
  ///
  /// - [`FunctionRefError::NoCell`] until the parent of `parent` has started it. An actor that
  ///   is made from outside its parent has no cell before that (`RepointableActorRef.scala:94-136`).
  /// - [`FunctionRefError::Ended`] once `parent` has ended its function references, or when
  ///   either system is gone.
  /// - [`FunctionRefError::NotAnActor`] when `parent` is not an actor, such as a function
  ///   reference or the dead letters.
  ///
  /// # Examples
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::actor::{
  ///   actor_ref::ActorRef, actor_system::WeakActorSystem, error::FunctionRefError, FunctionRef,
  /// };
  ///
  /// fn register_stage(system: &WeakActorSystem, parent: &ActorRef) -> Result<FunctionRef, FunctionRefError> {
  ///   system.try_add_function_ref(parent, "stage", |_sender, _message| {})
  /// }
  /// ```
  pub fn try_add_function_ref<H>(
    &self,
    parent: &ActorRef,
    name: &str,
    handler: H,
  ) -> Result<FunctionRef, FunctionRefError>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let ended = || FunctionRefError::Ended { parent: parent.path() };
    let _caller = self.executor.upgrade().ok_or_else(ended)?;
    let owner = Executor::actor_owner(parent).ok_or_else(ended)?;
    Executor::lend(&owner, |executor| executor.try_add_function_ref(parent, name, handler))
  }

  /// Removes the function reference `target` that was registered on the
  /// cell of `parent`.
  ///
  /// Mirrors `ActorCell.removeFunctionRef`: the reference's watchers receive
  /// `Terminated` and later messages to it go to dead letters. Removing it
  /// again changes nothing, and neither does removing it once the system is
  /// gone, as Pekko's stream stages ignore a failing removal in `postStop`
  /// (`ActorRefSource.scala:92-96`).
  ///
  /// # Panics
  ///
  /// Panics when `target` is not a function reference of `parent`, as the
  /// original's `require` fails.
  pub fn remove_function_ref(&self, parent: &ActorRef, target: &FunctionRef) {
    let Some(_caller) = self.executor.upgrade() else { return };
    if let Some(owner) = Executor::actor_owner(parent) {
      Executor::lend(&owner, |executor| executor.remove_function_ref(parent, target))
        .unwrap_or_else(|error| panic!("{error}"));
    }
  }

  /// Registers the function reference `watcher` to receive the `Terminated`
  /// of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch` reached through a non-owning handle.
  pub fn function_ref_watch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref()).map_or_else(
      || target.clone(),
      |owner| Executor::lend(&owner, |executor| executor.function_ref_watch(watcher, target)),
    )
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref()).map_or_else(
      || target.clone(),
      |owner| Executor::lend(&owner, |executor| executor.function_ref_unwatch(watcher, target)),
    )
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref())
      .is_some_and(|owner| Executor::lend(&owner, |executor| executor.function_ref_is_watching(watcher, target)))
  }

  /// Spawns the `/system` unsubscriber actor for the event stream whose
  /// subscription table is `bus` on `pekko.actor.internal-dispatcher`
  /// (`event/EventStreamUnsubscriber.scala:85-90`).
  pub(crate) fn start_event_stream_unsubscriber(&self, name: &str, bus: EventStreamBusWeak, debug: bool) -> ActorRef {
    Executor::lend(&self.upgrade(), |executor| executor.start_event_stream_unsubscriber(name, bus, debug))
  }

  /// Registers `callback` to run with the handle of every actor that stops.
  ///
  /// Mirrors the notification that Pekko's `ActorClassificationUnsubscriber`
  /// receives for the actors it watches. A component that is not an actor, such
  /// as an event bus, has no mailbox to receive a `Terminated` notice, so it
  /// registers here instead. The callback runs outside every lock of the
  /// executor, on the thread that drives the stop, and may call back into
  /// the system on that thread; a stop it causes is reported once the
  /// running callback returns.
  ///
  /// A callback that panics in a system with a `FailureCatcher` does not cut
  /// the stop short: the stop finishes, the other callbacks and the stops
  /// they cause are reported, and the panic is published as an `Error` on
  /// the event stream instead of reaching the caller, as Pekko's dispatcher
  /// reports a callback that throws (`AbstractDispatcher.scala:220-224`). The
  /// system keeps running. Without a catcher the panic unwinds out of the
  /// stop at once.
  ///
  /// An end of the system that a callback starts, by stopping `/user` or by
  /// calling
  /// [`ActorSystem::terminate`](crate::kernel::actor::actor_system::ActorSystem::terminate),
  /// keeps any queued stop notices alive for the callback queue to deliver,
  /// while system completion itself proceeds independently of this callback
  /// once the system is driven (`ActorSystem.scala:1335-1364`).
  pub fn on_termination<F>(&self, callback: F)
  where
    F: Fn(&ActorRef) + Send + 'static,
  {
    Executor::lend(&self.upgrade(), |executor| executor.on_termination(callback));
  }

  /// Registers `callback` to run once when the system terminates, reached
  /// through a non-owning handle.
  ///
  /// As [`ActorSystem::register_on_termination`](crate::kernel::actor::actor_system::ActorSystem::register_on_termination)
  /// does, the system runs the accepted callbacks after every actor has
  /// stopped, once each, in the reverse of the order they were registered.
  /// A call from `post_stop` on the thread that drives the end of the
  /// system reuses that call's permit with `std`, the end reserved by a
  /// stopped guardian included. A call from a termination callback is
  /// rejected because registration has closed.
  ///
  /// # Errors
  ///
  /// Returns [`RejectedExecutionError`] when the system has already
  /// terminated or has begun running its callbacks.
  pub fn register_on_termination<F>(&self, callback: F) -> Result<(), RejectedExecutionError>
  where
    F: FnOnce() + Send + 'static,
  {
    Executor::register_on_termination(&self.upgrade(), callback)
  }

  /// Returns the shard boundary of the system, when the system is
  /// still there.
  ///
  /// The boundary was handed to this handle in weak form when the
  /// system was created, so taking it never borrows the executor: a
  /// caller on another thread, or inside an actor, can take it while
  /// the executor is lent elsewhere. It answers `None` once the system
  /// is gone, which is how a stream made from the handle of a dropped
  /// system knows it has no system.
  pub(crate) fn shard_boundary(&self) -> Option<Arc<dyn ShardBoundary>> {
    self.executor.upgrade()?;
    self.boundary.upgrade()
  }

  /// Returns the gate the system checks before it posts to its shard
  /// boundary, when the system is still there.
  ///
  /// Like [`shard_boundary`](Self::shard_boundary), it reads the executor
  /// without taking its permit, so a stream made while the executor is lent
  /// elsewhere cannot panic on the borrow.
  pub(crate) fn boundary_gate(&self) -> Option<BoundaryGate> {
    self.executor.upgrade().map(|executor| executor.boundary_gate())
  }

  /// Asks `watcher` to watch `target` and to receive its `Terminated` notice.
  ///
  /// `watcher` does so in its own turn, like
  /// [`ActorSystem::watch`](crate::kernel::actor::actor_system::ActorSystem::watch).
  pub fn watch(&self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.upgrade(), |executor| executor.watch(watcher, target));
  }

  /// Asks `watcher` to stop watching `target` and to drop its notice.
  ///
  /// `watcher` does in its own turn what `ActorContext.unwatch` does.
  pub fn unwatch(&self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.upgrade(), |executor| executor.unwatch(watcher, target));
  }

  /// Asks `target` to stop. Its watchers are told once it has stopped.
  ///
  /// Mirrors `ActorSystem.stop` reached through a non-owning handle, which is
  /// how a probe or a test that only holds a `Weak` back-edge stops an actor.
  /// An actor with a mailbox stops in its own run. As in
  /// `ActorSystem.scala:970-979`, a top-level child (`/user/*` or `/system/*`)
  /// is stopped by its guardian through `StopChild`. The system guardian
  /// leaves `StopChild` unhandled while it waits for termination hooks. Every
  /// other target gets `Terminate` directly. A temporary ask or scatter-gather
  /// reply address and a `/system/<name>` function reference stop immediately.
  pub fn stop(&self, target: &ActorRef) {
    Executor::lend(&self.upgrade(), |executor| executor.stop_from_system(target));
  }

  /// Returns whether `target` is an actor or a function reference of this
  /// system.
  pub(crate) fn owns(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.owns(target))
  }

  /// Returns whether the system's scheduler has closed, which it does when
  /// the system ends; a system that is gone has closed it too.
  pub(crate) fn scheduler_is_closed(&self) -> bool {
    self.scheduler.upgrade().is_none_or(|scheduler| scheduler.is_closed())
  }

  /// Starts the end of the system without running its coordinated shutdown.
  ///
  /// Mirrors `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1143-1148`),
  /// which the coordinated shutdown calls in its last phase and which only
  /// asks the guardian to stop. Calling it again changes nothing.
  pub(crate) fn final_terminate(&self) {
    if let Some(executor) = self.executor.upgrade() {
      Executor::lend(&executor, |executor| executor.begin_termination());
    }
  }

  /// Returns the [`CoordinatedShutdown`] extension of this system, creating
  /// and publishing it on the first call, or `None` when the system is gone
  /// or a prior registration failed.
  ///
  /// Uses the same publication path as [`terminate`](Self::terminate).
  #[must_use]
  pub fn coordinated_shutdown(&self) -> Option<Arc<CoordinatedShutdown>> {
    let executor = self.executor.upgrade()?;
    let extensions = executor.extension_registry()?;
    extensions.get_or_publish_coordinated_shutdown(|| CoordinatedShutdownId::create_from_weak(self, &executor))
  }

  /// Starts the end of the system and returns its end.
  ///
  /// Mirrors
  /// [`ActorSystem::terminate`](crate::kernel::actor::actor_system::ActorSystem::terminate)
  /// reached through a non-owning handle, such as a scheduled task or an
  /// actor's `context.system()`. When `run-by-actor-system-terminate` is on,
  /// it looks up or publishes the system's [`CoordinatedShutdown`] and runs it
  /// with [`ActorSystemTerminateReason`], whose last phase terminates the
  /// system. Otherwise, or when the shutdown's phases leave out
  /// `actor-system-terminate`, it starts the end directly. Calling it again
  /// answers the same handle.
  pub fn terminate(&self) -> TerminationFuture {
    let executor = self.upgrade();
    executor.mark_told_to_end();
    if !executor.is_terminated() {
      let coordinated = if executor.run_by_actor_system_terminate() {
        executor.extension_registry().and_then(|extensions| {
          extensions.get_or_publish_coordinated_shutdown(|| CoordinatedShutdownId::create_from_weak(self, &executor))
        })
      } else {
        None
      };
      match coordinated.filter(|coordinated| coordinated.terminates_system()) {
        | Some(coordinated) => {
          let (_future, started) = coordinated.run_from_reporting_start(ActorSystemTerminateReason, None);
          if started && !executor.try_hand_end_to_pool() {
            executor.drain_internal_tasks();
          }
        },
        | None => {
          Executor::lend(&executor, |executor| executor.begin_termination());
        },
      }
    }
    executor.termination_future()
  }

  /// Asks the guardian of `target` to stop it, from any thread, when `target`
  /// is a child of `/user` or `/system`. Returns whether `target` has such a
  /// guardian and the request was handed to that guardian's route; nothing is
  /// sent for any other target. Once the system has closed its routes at the
  /// end of termination, the route drops the request as it drops every
  /// message posted to the system then, and the call still returns true.
  ///
  /// Mirrors the top-level branches of `ActorSystem.stop`
  /// (`ActorSystem.scala:970-979`), which tell the guardian
  /// `StopChild(actor)` and return. The call does not take the system's
  /// permit, so a thread that is not driving the system can make it while
  /// another thread drives. The guardian stops `target` when the system next
  /// runs it, in the order its queue holds, and the watchers of `target` are
  /// told once it has stopped. A function reference under `/system` stops
  /// then too, where [`stop`](Self::stop) stops it at once. While the system
  /// guardian waits for termination hooks it leaves the request for an actor
  /// unhandled, as [`stop`](Self::stop) does, and still stops a function
  /// reference, which [`stop`](Self::stop) stops in every phase. Pekko stops
  /// any other target directly, which needs the permit here; use
  /// [`stop`](Self::stop) for it.
  pub fn stop_through_guardian(&self, target: &ActorRef) -> bool {
    let executor = self.upgrade();
    if executor.owns(target) && target.function_ref_state().is_some() {
      executor.stop(target);
      return true;
    }
    executor.tell_guardian_to_stop(target)
  }

  /// Returns whether the actor behind `target` has ended.
  ///
  /// Mirrors
  /// [`ActorSystem::is_actor_terminated`](crate::kernel::actor::actor_system::ActorSystem::is_actor_terminated)
  /// reached through a non-owning handle, with the same limits: false until the
  /// mailbox of the actor is closed, whatever the actor does.
  pub fn is_actor_terminated(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.is_actor_terminated(target))
  }

  /// Runs every mailbox that has work, and delivers every message waiting at
  /// the boundary, until nothing is left. A mailbox runs up to the
  /// throughput of its dispatcher at a time.
  ///
  /// It first runs the work of the system's scheduler whose time has come,
  /// such as the timers of `ActorContext::timers()`, without holding the
  /// system's permit, so the messages that work sends are among those the call
  /// delivers (#938). It does so again when more work comes due before
  /// nothing is left. So the call does not end while the handling of a
  /// repeating timer's message takes longer than the period of the timer.
  ///
  /// Where the scheduler has a thread of its own, that thread alone runs its
  /// work, as Pekko's timer thread does, and the call does not wait for it.
  pub fn run_until_idle(&self) {
    let executor = self.upgrade();
    executor.fire_due_tasks_around(|| {
      Executor::drain(&executor, |executor| executor.run_until_idle());
    });
  }

  /// Delivers at most one message of the manually driven dispatcher and
  /// returns whether it delivered one.
  ///
  /// This is a stepping aid for tests that check a deadline between
  /// messages; it is not one run of a mailbox. A run of a mailbox handles up
  /// to `throughput` messages; `run_one` hands a single message to a single
  /// actor and then returns, whatever the throughput of its dispatcher is.
  /// Use `run_until_idle` to drive the system the way a dispatcher does.
  ///
  /// An actor on the calling-thread dispatcher that this step reaches - a
  /// `tell` from the handler of the message, or a child the step starts -
  /// runs on this thread inside the step, until its mailbox is empty, when
  /// that send reserves the actor's mailbox, as Pekko's
  /// `CallingThreadDispatcher.dispatch` runs it on the sender's thread
  /// (`CallingThreadDispatcher.scala:232-246`). Those messages are not the
  /// one message of the step: the budget covers the mailbox the step takes
  /// from the dispatcher (#259). A send to an actor whose run is reserved
  /// already, and waits for the system, only adds to its queue; that run
  /// waits for a later step.
  ///
  /// It keeps running ready mailboxes that only have system messages to
  /// handle until it delivers one message or nothing is ready. Returns
  /// false if this call delivered neither a normal message nor an
  /// envelope.
  ///
  /// It first takes at most one envelope from the boundary and puts it
  /// behind the work that waits, so a call that delivers an envelope
  /// taken at that first step, such as an internal notice the event
  /// stream posted before the call, counts it and returns `true`. A
  /// notice posted during the call itself, after that first take - for
  /// example by the `pre_start` of an actor the call creates - is not
  /// delivered by that call: when the call then delivers no message and
  /// no envelope it returns `false`, and the notice waits for the next
  /// call.
  ///
  /// It first runs the work of the system's scheduler whose time has come,
  /// such as the timers of `ActorContext::timers()`, without holding the
  /// system's permit, so the messages that work sends are among those the call
  /// delivers (#938). With a catch-up tick budget
  /// ([`SchedulerSettings::with_catch_up_tick_budget`](crate::kernel::actor::actor_system::configuration::SchedulerSettings::with_catch_up_tick_budget))
  /// it steps at most that many wheel ticks; the next call goes on from
  /// there (#1710). Where the scheduler has a thread of its own, the step
  /// leaves that work to it.
  pub fn run_one(&self) -> bool {
    // The upgraded executor is held for the whole call, as in
    // `run_until_idle`: the publication of a held debug event can
    // outlive the strong system handle.
    let executor = self.upgrade();
    executor.fire_due_tasks_in_turn();
    executor.drain_internal_tasks();
    Self::drive_one(&executor)
  }

  /// Like [`Self::run_one`], without firing due scheduler tasks on the
  /// caller's thread. On a system without pools, a receive timeout that is
  /// due waits as long as such a task does.
  #[cfg(feature = "test-support")]
  pub fn try_run_one(&self) -> Option<bool> {
    let executor = self.upgrade();
    Some(Self::drive_one(&executor))
  }

  pub(super) fn drive_one(executor: &Arc<Executor>) -> bool {
    Executor::lend(executor, |executor| executor.run_one())
  }

  /// Returns whether the actor system has finished startup initialization.
  ///
  /// Mirrors the initialization check of `ActorSystemImpl.assertInitialized`.
  pub fn is_initialized(&self) -> bool {
    self.upgrade().is_initialized()
  }

  /// Panics if the actor system has not finished startup initialization.
  ///
  /// Mirrors `ActorSystemImpl.assertInitialized`.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is not initialized yet.
  pub fn assert_initialized(&self) {
    assert!(self.is_initialized(), "ActorSystem is not yet initialized");
  }

  /// Waits at most `max` for work for the system: a mailbox with a message
  /// to handle, a message at the boundary, a message that one of the
  /// system's function references handled, or, when no thread runs the
  /// system's scheduler, a scheduled task whose time has come. Returns
  /// whether work came, without delivering a message or running the task;
  /// call `run_one` or `run_until_idle` to do so.
  pub fn await_envelope(&self, max: Duration) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.await_envelope(max))
  }
}

impl Clone for WeakActorSystem {
  fn clone(&self) -> Self {
    Self {
      name: self.name.clone(),
      executor: self.executor.clone(),
      boundary: self.boundary.clone(),
      dead_letters: self.dead_letters.clone(),
      scheduler: self.scheduler.clone(),
      default_task_executor: self.default_task_executor.clone(),
    }
  }
}
