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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor system and its lifecycle.

#[cfg(test)]
mod actor_system_name_pbt_test;
#[cfg(test)]
mod actor_system_test;
#[cfg(test)]
mod system_scheduler_drive_mbt_test;

mod actor_name_arg;
mod actor_name_arg_seal;
#[cfg(feature = "blocking-api")]
pub mod blocking;
pub mod configuration;
pub mod coordinated_shutdown;
mod dispatchers;
mod drive_control;
mod extension_reservation;
mod extensions;
mod function_refs;
mod guardians;
mod invalid_actor_system_name_error;
mod platform;
mod rejected_execution_error;
mod selection;
mod startup;
mod system_parts;
mod system_platform;
mod system_uid;
pub mod termination;
#[cfg(feature = "test-support")]
mod test_actor_calls;
mod weak_actor_system;

use alloc::string::String;
use core::{
  any::{self, Any},
  fmt,
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
#[cfg(feature = "test-support")]
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{Clock, DeadLetterTrampoline};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::coordinated_shutdown::ActorSystemTerminateReason;
use crate::kernel::actor::actor_system::extensions::ExtensionAccess;
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::DeadLetterLogLimit;
use crate::kernel::actor::dead_letter::DeadLetterSettings;
use crate::kernel::actor::dead_letter::DeadLetterSuppression;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::error::InvalidActorNameError;
use crate::kernel::actor::logging::EventSink;
use crate::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use crate::kernel::actor::scheduler::Scheduler;
use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::system_driver::DriverAttachError;
use crate::kernel::actor::Dropped;
use crate::kernel::actor::FunctionRef;
use crate::kernel::actor::Props;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::message_queue::ControlMessage;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStream;
use crate::kernel::execution_host;
use crate::kernel::executor::Executor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::runtime_setup::ManualRuntimeRequired;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;

pub use actor_name_arg::ActorNameArg;
pub use drive_control::DriveControl;
pub(crate) use extensions::ExtensionRegistry;
pub use invalid_actor_system_name_error::InvalidActorSystemNameError;
pub use rejected_execution_error::RejectedExecutionError;
pub(crate) use system_parts::SystemParts;
pub(crate) use system_platform::SystemPlatform;
pub(crate) use system_uid::SystemUid;
pub use weak_actor_system::WeakActorSystem;

/// The root of an actor hierarchy, named by the caller at creation.
///
/// Mirrors `org.apache.pekko.actor.ActorSystem` for the lifecycle the ported
/// tests need: creating a system by name on a given shard boundary, starting
/// actors with `actor_of`, driving their messages to completion, stopping an
/// actor, and terminating the system. Dispatchers and guardians belong to
/// later goals.
///
/// The executor sits behind an `Arc` so that a [`WeakActorSystem`] can
/// reach it after the guardian is gone. The system's typed adapter shares
/// that executor, and the original system owns shutdown on drop.
///
/// The system is `Send + Sync` from stage 1 of #234. A call takes the
/// system's execution permit for its duration. A call made from inside
/// `receive` on the same thread reuses the permit, as Pekko lets an actor
/// call its system. Before stage 5, a call from another thread while the
/// permit is held panics with "already borrowed: re-entrant or concurrent
/// use". With `no_std`, a call from inside `receive` reuses the permit only
/// when the boundary names the caller's execution context
/// (`ShardBoundary::reentry_context_id`), and is refused in the same way
/// otherwise (#689).
///
/// Whether the system has been terminated is kept by the executor, so a handle
/// that reaches the system by its weak reference is refused in exactly the same
/// way as this value.
pub struct ActorSystem {
  name: String,
  executor: Arc<Executor>,
  when_terminated: TerminationFuture,
  boundary: Weak<dyn ShardBoundary>,
  dead_letters: Weak<ActorRef>,
  scheduler: Arc<SystemScheduler>,
  default_task_executor: Arc<dyn TaskExecutor>,
  execution_context: Arc<dyn TaskExecutor>,
  event_stream: EventStream,
  setup: ActorSystemSetup,
  extensions: ExtensionAccess,
  platform: SystemPlatform,
}

impl ActorSystem {
  /// Installs the trampoline the system's dead letter publications run
  /// through, replacing the one installed before.
  ///
  /// A system created with [`new`](Self::new) publishes through the
  /// kernel's own trampoline, which keeps one queue per system. The
  /// standard-library trampoline keeps its queue on the sender's thread
  /// instead, shared by every system on that thread that installed it.
  pub fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>) {
    Executor::lend(&self.executor, |executor| executor.set_dead_letter_trampoline(trampoline));
  }

  /// Installs `sink`, which receives the log events the system raises.
  ///
  /// Mirrors the role of Pekko's event stream for the failures of a faulty
  /// actor: a test attaches a sink to watch the `Error` events of a stopped or
  /// restarted child. The sink also receives a `Warning` for every message an
  /// actor reports through `ActorContext::unhandled`, in the place of Pekko's
  /// `TestEventListener`; the event stream gets the `UnhandledMessage` either
  /// way. A sink outside tests therefore sees one warning per unhandled
  /// message. A system created without a sink drops the events.
  pub fn set_event_sink(&self, sink: Arc<dyn EventSink>) {
    Executor::lend(&self.executor, |executor| executor.set_event_sink(sink));
  }

  /// Returns the random uid the system drew when it started.
  ///
  /// Mirrors `ActorSystem.uid` (`provider.systemUid`), which Pekko marks
  /// internal; the port makes it public so that a logger in another crate can
  /// put it in its output as `Slf4jLogger` puts `pekkoUid`.
  pub fn uid(&self) -> i64 {
    self.executor.system_uid()
  }

  /// Returns the name the system was created with.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the setup the system was created with.
  ///
  /// Mirrors `system.settings.setup`. The port has no settings layer, so the
  /// system returns its setup directly. A system created with
  /// [`new`](Self::new) returns an empty setup.
  pub fn setup(&self) -> &ActorSystemSetup {
    &self.setup
  }

  /// Returns whether the system enables process exit on fatal errors.
  ///
  /// Mirrors `ActorSystem.Settings.JvmExitOnFatalError`. This reads the
  /// setting fixed at construction, including after the system terminates.
  pub fn exit_on_fatal_error(&self) -> bool {
    self.executor.exit_on_fatal_error()
  }

  /// Starts the actor a recipe describes and returns a handle to it.
  ///
  /// Each call hands out a handle with a fresh identifier and generation zero,
  /// so handles of different actors compare unequal. The actor is started below
  /// `/user`, with the default supervisor strategy, as the guardian does for a
  /// top-level actor. The call returns before `pre_start` runs: the actor
  /// starts in its own run, once the dispatcher has run it, as Pekko's
  /// `actorOf` returns once it has enqueued `Create`.
  ///
  /// Panics once the system has been terminated, with the same cause as Pekko,
  /// which throws `IllegalStateException` from `attachChild` when a defunct
  /// guardian cannot create children.
  ///
  /// # Panics
  ///
  /// Panics when the actor is refused, for example because the system has terminated.
  pub fn actor_of(&mut self, props: Props) -> ActorRef {
    match self.try_actor_of(props, None) {
      | Ok(reference) => reference,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts a top-level actor after both the name checks and the
  /// configuration checks, answering with the refusal instead of
  /// throwing it.
  ///
  /// Mirrors `ActorSystem.actorOf(props, name)`, which throws
  /// `InvalidActorNameException` for a name that is taken, empty, or
  /// malformed, `IllegalStateException` on a terminated system, and
  /// `ConfigurationException` for a configuration that fails
  /// verification. The name is free again once the actor that holds it
  /// has stopped. The port returns these refusals as one
  /// [`ActorCreationError`].
  ///
  /// The name is taken as an [`ActorNameArg`]: a reference to a
  /// type that implements `AsRef<str>` is the name, and `None` (an
  /// `Option` spelling) stands for Pekko's `null` name in
  /// `actorOf(props, null)`, which is refused as an invalid name
  /// whose message mentions `null`. That is the opposite of
  /// [`try_actor_of`](Self::try_actor_of), whose `None` asks for an
  /// automatically generated name, as Pekko's `actorOf(props)` does.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`]
  /// when the name, system state, or configuration is refused.
  pub fn actor_of_named<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError> {
    match name.into_option() {
      | Some(name) => self.try_actor_of(props, Some(name)),
      | None => {
        Executor::lend(&self.executor, |executor| executor.refuse_outside_top_level(Some("null")))?;
        Err(InvalidActorNameError::null_name().into())
      },
    }
  }

  /// Starts a top-level actor, named when `name` is given, after both
  /// the name checks and the configuration checks.
  ///
  /// This is the combined entry point the two Pekko `actorOf` forms
  /// share: both checks always run, the name checks first.
  /// [`actor_of`](Self::actor_of) is this call with no name, panicking
  /// on a refusal as Pekko throws.
  ///
  /// Here `None` means no name was requested: the actor receives an
  /// automatically generated name, as with Pekko's `actorOf(props)`.
  /// That is the opposite of [`actor_of_named`](Self::actor_of_named),
  /// whose `None` stands for Pekko's `null` name in
  /// `actorOf(props, null)` and is refused.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`]
  /// when the name, system state, or configuration is refused.
  pub fn try_actor_of(&mut self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    Executor::lend(&self.executor, |executor| executor.try_attach_user(props, name))
  }

  /// Resolves `path` to a handle, as `ActorRefProvider.resolveActorRef`
  /// does.
  ///
  /// A live actor resolves to its own handle; a guardian path (`/`,
  /// `/user`, `/system`) resolves to the guardian's handle; any other
  /// path of this system resolves to a handle that keeps the path and
  /// answers nothing (Pekko's `EmptyLocalActorRef`); a path whose root
  /// belongs to another system resolves to the dead letters.
  pub fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.resolve_actor_ref(path))
  }

  /// Resolves the text of a path to a handle, as `ActorRefProvider.resolveActorRef(path: String)` does.
  ///
  /// The provider of the system answers. It can keep the handles of the texts that it has seen lately, as the
  /// remote provider does. A text that is no path resolves to the dead letters.
  pub fn resolve_actor_ref_str(&self, path: &str) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.resolve_actor_ref_str(path))
  }

  /// Asks `target` to stop. Its watchers are told once it has stopped.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSystem.stop`. An actor with a mailbox
  /// stops in its own run. A top-level child (`/user/*` or
  /// `/system/*`) is stopped by its guardian, which takes a `StopChild` as an
  /// ordinary message (`ActorSystem.scala:970-979`) and then sends the child
  /// `Terminate`. A mailbox handles a system message before the next ordinary
  /// one, so the messages the child still holds then become dead letters. A
  /// guardian that has stopped reports the stop as a `DeadLetter`. The system
  /// guardian leaves `StopChild` unhandled while it waits for termination
  /// hooks. Every other target gets `Terminate` directly. A temporary ask or scatter-gather reply address and a
  /// `/system/<name>` function reference stop immediately.
  pub fn stop(&mut self, target: &ActorRef) {
    Executor::lend(&self.executor, |executor| executor.stop_from_system(target));
  }

  /// Asks `watcher` to watch `target` and to receive its `Terminated` notice.
  ///
  /// `watcher` gets a `Watch` system message, as the provider sends one to the
  /// system guardian (`ActorRefProvider.scala:624-625`), and does in its own
  /// turn what `ActorContext.watch` does. So this method returns before the
  /// watch is in place, and a `watcher` that already watches `target` with a
  /// message of its own (`watch_with`) fails in that turn. The target can be an
  /// actor from another system in the same process, a function reference, or an
  /// `ask` reply address.
  pub fn watch(&mut self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.executor, |executor| executor.watch(watcher, target));
  }

  /// Tells every actor of this system that has remote references that the node at `address` is
  /// gone, as [`WeakActorSystem::publish_address_terminated`] does.
  #[doc(hidden)]
  pub fn publish_address_terminated(&self, address: Address) {
    Executor::lend(&self.executor, |executor| executor.publish_address_terminated(address));
  }

  /// Returns whether the actor behind `target` has ended.
  ///
  /// Mirrors `ActorRef.isTerminated` for the actors and function references of
  /// this system. An actor has ended once its mailbox is closed, which follows
  /// its `post_stop`. Until then the answer is false, whatever the actor does:
  /// while it waits for a message, while it handles one, and while a thread
  /// that runs it stands between two messages. A restart changes nothing,
  /// because the restarted cell answers for the same identifier and
  /// generation. A guardian of this system, a handle of another system and the
  /// reply address of an `ask` have no cell here, and the answer for them is
  /// true (#2574). [`ActorRef::is_terminated`] knows the first two.
  pub fn is_actor_terminated(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_actor_terminated(target))
  }

  /// Starts a handle whose shard runs `handler` for each delivered message.
  ///
  /// This is how the port expresses Pekko's test actor, which runs on the
  /// calling-thread dispatcher: the handle shares no cell, and posting to it
  /// runs the handler before the sender returns. The path is
  /// `<root>/system/<name>`, mirroring `systemActorOf`.
  ///
  /// # Panics
  ///
  /// Panics while `/system` stops and once the system has ended, as `actor_of`
  /// does: Pekko's `systemActorOf` asks the guardian for a child, and a guardian
  /// that stops takes none.
  pub fn function_ref<H>(&mut self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    Executor::lend(&self.executor, |executor| executor.function_ref(name, handler))
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch`, lent through the system because the
  /// handle itself holds no executor reference.
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.function_ref_watch(watcher, target))
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.function_ref_unwatch(watcher, target))
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`: the registration survives the
  /// target's end until the reference unwatches or stops.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    Executor::lend(&self.executor, |executor| executor.function_ref_is_watching(watcher, target))
  }

  /// Returns a handle that can reach the executor without owning the system.
  pub fn downgrade(&self) -> WeakActorSystem {
    WeakActorSystem::new(
      self.name.clone(),
      Arc::downgrade(&self.executor),
      self.boundary.clone(),
      self.dead_letters.clone(),
      Arc::downgrade(&self.scheduler),
      Arc::downgrade(&self.default_task_executor),
    )
  }

  /// Returns the scheduler of the system.
  ///
  /// Mirrors `ActorSystem.scheduler`.
  pub fn scheduler(&self) -> Arc<dyn Scheduler> {
    self.scheduler.as_scheduler_arc()
  }

  /// What makes the locks of the system.
  pub(crate) fn locks(&self) -> Arc<dyn LockFactory> {
    Arc::clone(&self.executor.locks)
  }

  pub(crate) fn scheduler_clock(&self) -> Option<Arc<dyn Clock>> {
    self.scheduler.monotonic_clock()
  }

  /// Returns the monotonic clock backing this system's scheduler, when available.
  #[must_use]
  pub fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    self.scheduler_clock()
  }

  /// Returns the default task executor used for scheduled tasks on this system.
  ///
  /// It is the default dispatcher when that has threads. Otherwise a task that
  /// the thread of the system's own scheduler takes out runs on threads that the
  /// boundary provides, as a task of the [execution context] does. A task runs
  /// in place when somebody drives the system and so takes it out, when the user
  /// supplied the scheduler, and when the boundary provides no threads or the
  /// platform cannot tell them apart.
  ///
  /// [execution context]: Self::execution_context
  pub fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.default_task_executor)
  }

  /// Returns the execution context of the system's default dispatcher.
  ///
  /// Mirrors `ActorSystem.dispatcher` (`ActorSystem.scala:381`) when used as an
  /// `ExecutionContext`: submitted tasks run on the default dispatcher's
  /// executor without blocking the caller when the platform supplies threads,
  /// task panics are caught and reported as `TaskInvocation` errors, and
  /// explicit failures are reported under `org.apache.pekko.dispatch.Dispatcher`.
  pub fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.execution_context)
  }

  /// Advances the system's scheduler by a single deterministic tick step,
  /// unless it has a thread of its own.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn advance_scheduler_tick(&self) -> TickOutcome {
    self.scheduler.next_tick()
  }

  /// Returns the event stream of the system.
  ///
  /// Mirrors `ActorSystem.eventStream`: the returned handle shares the
  /// subscribers of this system, so subscribing to it reaches the same stream
  /// that the system publishes its own events to.
  pub fn event_stream(&self) -> EventStream {
    self.event_stream.clone()
  }

  /// Registers the payload type `T` for dead letter suppression.
  ///
  /// Mirrors the run-time half of Pekko's `DeadLetterSuppression` marker
  /// trait: Rust cannot test trait membership at run time, so the system
  /// records the type's identity in the table the dead letter routing
  /// rules read. A message whose payload is a registered type is reported
  /// as a `SuppressedDeadLetter` and never counted by the dead letter
  /// listener.
  pub fn register_dead_letter_suppression<T: Any + DeadLetterSuppression>(&self) {
    Executor::lend(&self.executor, |executor| executor.register_dead_letter_suppression(any::TypeId::of::<T>()));
  }

  /// Registers `T` as a message type that does not influence the receive
  /// timeout.
  ///
  /// Mirrors the marker trait `NotInfluenceReceiveTimeout` in Pekko. Call
  /// before the first message is delivered in this system.
  pub fn register_not_influence_receive_timeout<T: Any + NotInfluenceReceiveTimeout>(&self) {
    Executor::lend(&self.executor, |executor| executor.register_not_influence_receive_timeout(any::TypeId::of::<T>()));
  }

  /// Registers `T` as a control message prioritized by control-aware
  /// mailboxes.
  ///
  /// Mirrors the run-time half of Pekko's `ControlMessage` marker trait: Rust
  /// cannot test trait membership at run time, so the system records the
  /// type's identity in the table control-aware mailboxes read.
  pub fn register_control_message<T: Any + ControlMessage>(&self) {
    Executor::lend(&self.executor, |executor| executor.register_control_message(any::TypeId::of::<T>()));
  }

  /// Returns whether `message` does not influence the receive timeout.
  ///
  /// Test-only view of the classification, mirroring the `private[pekko]`
  /// `ReceiveTimeoutCompat`. Not a public API promise.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn is_not_influence_receive_timeout(&self, message: &Message) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_not_influence_receive_timeout(message))
  }

  /// Starts the dead letter listener with `settings` and returns its
  /// handle, replacing the listener that is already running.
  ///
  /// Mirrors the `DeadLetterListener` a Pekko system starts at start-up
  /// when `pekko.log-dead-letters` is not off. A system starts one with
  /// the [`DeadLetterSettings`] in its setup, or the defaults when the
  /// setup holds none, so this entry is the way to change the settings
  /// of a running system: the previous listener is unsubscribed and
  /// stopped first, as Pekko's listener unsubscribes itself in
  /// `postStop`. The port has no configuration layer for the two
  /// settings, so the caller hands them in as a value.
  ///
  /// The first listener is `/system/deadLetterListener`. `/system` keeps that name
  /// until it has handled the end of the actor (`dungeon/Children.scala:132-146`),
  /// so the ones that replace it are `deadLetterListener-2` and so on.
  ///
  /// # Panics
  ///
  /// Panics while `/system` stops and once the system has ended, because `/system`
  /// takes no child then.
  pub fn start_dead_letter_listener(&mut self, settings: DeadLetterSettings) -> ActorRef {
    // The subscription is made here, after the executor lock is
    // released: subscribing registers the listener with the unsubscriber,
    // whose watch locks the executor again and would panic on the
    // lock the executor's own start still holds. With the limit `Off`
    // the listener is not subscribed at all: Pekko's listener
    // with dead letter logging off never receives an event, so the handle
    // is created and returned without a subscription.
    let limit = settings.limit();
    let previous = Executor::lend(&self.executor, |executor| executor.take_dead_letter_listener());
    if let Some(previous) = previous {
      self.event_stream.unsubscribe_all(Some(previous.clone()));
      Executor::lend(&self.executor, |executor| executor.stop(&previous));
    }
    let listener = Executor::lend(&self.executor, |executor| executor.start_dead_letter_listener(settings))
      .unwrap_or_else(|error| panic!("{error}"));
    if limit != DeadLetterLogLimit::Off {
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<Dropped>());
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>());
    }
    listener
  }

  /// Returns the handle that absorbs messages which no actor takes.
  ///
  /// Mirrors `ActorSystem.deadLetters`. Pekko names the handle below the root
  /// path; the port makes one when the system is created and answers that same
  /// handle afterwards.
  ///
  /// # Panics
  ///
  /// Panics when the actor system is gone.
  pub fn dead_letters(&self) -> ActorRef {
    self.dead_letters.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name)).as_ref().clone()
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
  ///
  /// # Panics
  ///
  /// Panics on a system whose runtime
  /// [runs it](crate::kernel::runtime_setup::PreparedBoundary::running_itself)
  /// or that has an attached
  /// [`SystemDriver`](crate::kernel::actor::system_driver::SystemDriver).
  #[track_caller]
  pub fn run_until_idle(&mut self) {
    if let Err(refusal) = self.run_until_idle_checked() {
      panic!("{refusal}");
    }
  }

  /// Runs every ready mailbox and boundary message until nothing is left,
  /// returning an error instead of panicking when the system is not
  /// caller-driven.
  ///
  /// # Errors
  ///
  /// Returns [`ManualRuntimeRequired`] without running any work when the
  /// system runs on its own threads or has an attached
  /// [`SystemDriver`](crate::kernel::actor::system_driver::SystemDriver).
  pub fn run_until_idle_checked(&mut self) -> Result<(), ManualRuntimeRequired> {
    let _manual = self.executor.enter_manual_drive()?;
    self.drive_until_idle();
    Ok(())
  }

  fn drive_until_idle(&self) {
    self.executor.fire_due_tasks_around(|| self.drain_until_idle());
  }

  /// Delivers at most one message of the manually driven dispatcher and
  /// returns whether it delivered one.
  ///
  /// It takes the same step as [`WeakActorSystem::run_one`], which says what
  /// the step counts, the envelope it takes first, the scheduler work it
  /// runs, and the calling-thread actors it reaches.
  ///
  /// # Panics
  ///
  /// Panics as [`run_until_idle`](Self::run_until_idle) does.
  #[track_caller]
  pub fn run_one(&mut self) -> bool {
    match self.run_one_checked() {
      | Ok(delivered) => delivered,
      | Err(refusal) => panic!("{refusal}"),
    }
  }

  /// Delivers at most one message of the manually driven dispatcher, returning
  /// an error instead of panicking when the system is not caller-driven.
  ///
  /// # Errors
  ///
  /// Returns [`ManualRuntimeRequired`] without running any work when the
  /// system runs on its own threads or has an attached
  /// [`SystemDriver`](crate::kernel::actor::system_driver::SystemDriver).
  pub fn run_one_checked(&mut self) -> Result<bool, ManualRuntimeRequired> {
    let _manual = self.executor.enter_manual_drive()?;
    Ok(WeakActorSystem::take_turn(&self.executor))
  }

  pub(crate) fn attach_driver(&self) -> Result<(), DriverAttachError> {
    self.executor.attach_driver()
  }

  /// Like [`Self::run_one`], except it does not fire due scheduler tasks on
  /// the caller's thread. On a system without pools, a receive timeout that is
  /// due waits as long as such a task does. Executes `drive_one` synchronously
  /// and always returns `Some(delivered)`.
  #[cfg(feature = "test-support")]
  pub fn try_run_one(&mut self) -> Option<bool> {
    Some(WeakActorSystem::drive_one(&self.executor))
  }

  /// Waits at most `max` for work for the system: a mailbox with a message
  /// to handle, a message at the boundary, a message that one of the
  /// system's function references handled, or, when no thread runs the
  /// system's scheduler, a scheduled task whose time has come. Returns
  /// whether work came, without delivering a message or running the task;
  /// call `run_one` or `run_until_idle` to do so.
  pub fn await_envelope(&mut self, max: Duration) -> bool {
    Executor::lend(&self.executor, |executor| executor.await_envelope(max))
  }

  /// Whether a turn left scheduler work due under the catch-up tick budget
  /// (`SchedulerSettings::with_catch_up_tick_budget`, #1710).
  fn scheduler_is_catching_up(&self) -> bool {
    self.scheduler.is_catching_up()
  }

  fn next_async_wait(&self) -> Option<Duration> {
    // Runs nothing: lending the executor can also drive a reserved termination
    // and run its callbacks. The scheduler may note that it turned this context
    // away, so that the one that steps the wheel goes on (#3067).
    let timer = self.executor.time_until_next_timer();
    timer.into_iter().chain(self.scheduler.time_until_next_tick()).min()
  }

  /// Returns the end of the system, completing when it terminates.
  ///
  /// Mirrors `ActorSystem.whenTerminated` (`ActorSystem.scala:710`): it
  /// completes with the root guardian's [`Terminated`]. A failure of `/user` or
  /// `/system` ends the system normally, as the original's root guardian
  /// strategy stops it without a failure of its own. After a failure of the root
  /// guardian itself, such as a `Kill` for it, every actor stops, and the future
  /// never completes (`ActorRefProvider.scala:462`, `:483-491`).
  ///
  /// The call only copies a handle: it does not borrow the executor, so it
  /// can be taken from inside `receive` or after the system has been dropped.
  ///
  /// [`Terminated`]: crate::kernel::actor::Terminated
  pub fn when_terminated(&self) -> TerminationFuture {
    self.when_terminated.clone()
  }

  /// Starts the end of the system and returns its end.
  ///
  /// Mirrors `ActorSystem.terminate` (`ActorSystem.scala:680`, `:1120-1135`),
  /// which only starts the shutdown: the end goes on as the system is driven,
  /// where Pekko's dispatcher threads do that work. A system whose default
  /// dispatcher runs on a pool with threads of its own has the pool's threads
  /// drive it on (#2317), and where a run of theirs returns they deliver what
  /// waits at the boundary for the guardians, such as a termination hook's
  /// answer (#2337); one whose default dispatcher has no such pool, or whose
  /// default executor runs tasks on the caller's thread, goes on as its
  /// caller drives it. When
  /// `run-by-actor-system-terminate` is on, the call runs the system's
  /// [`CoordinatedShutdown`](crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown)
  /// with [`ActorSystemTerminateReason`], whose last phase terminates the
  /// system. Otherwise, or when the shutdown's phases leave out
  /// `actor-system-terminate`, the call starts the end directly. Calling it
  /// again answers the same handle, as in Pekko.
  pub fn terminate(&self) -> TerminationFuture {
    self.executor.mark_told_to_end();
    if !self.is_terminated() {
      let coordinated = if self.executor.runs_coordinated_shutdown() { self.coordinated_shutdown() } else { None };
      match coordinated.filter(|coordinated| coordinated.terminates_system()) {
        | Some(coordinated) => {
          let (_future, started) = coordinated.run_from_reporting_start(ActorSystemTerminateReason, None);
          if started && !self.executor.try_hand_end_to_pool() {
            self.executor.drain_internal_tasks();
          }
        },
        | None => self.final_terminate(),
      }
    }
    self.when_terminated.clone()
  }

  /// Starts the end of the system without running its coordinated shutdown.
  ///
  /// Mirrors `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1143-1148`).
  fn final_terminate(&self) {
    if !self.is_terminated() {
      Executor::lend(&self.executor, |executor| executor.begin_termination());
    }
  }

  /// Registers `callback` to run once when the system terminates.
  ///
  /// Mirrors `ActorSystem.registerOnTermination`. The system runs the
  /// callbacks it has accepted after every actor has stopped, once each, in
  /// the reverse of the order they were registered. A call made once
  /// registration has closed - after the system has terminated, or from
  /// inside a callback - is refused instead of being dropped silently.
  ///
  /// The scheduler of the system closes after the last callback has returned
  /// and before [`when_terminated`](Self::when_terminated) completes, as
  /// Pekko's `stopScheduler()` runs last (`ActorSystem.scala:1093`). So a
  /// callback may still schedule work. What waits when the scheduler closes
  /// does not run, unless its task asks to run on close.
  ///
  /// After a failure of the root guardian no callback runs and the scheduler
  /// goes on, because Pekko runs them when `whenTerminated` completes
  /// (`ActorSystem.scala:1340-1342`), and it never does. The drop of the system
  /// drops the callbacks.
  ///
  /// # Errors
  ///
  /// Returns [`RejectedExecutionError`] when the system has already
  /// terminated or has begun running its callbacks.
  pub fn register_on_termination<F>(&self, callback: F) -> Result<(), RejectedExecutionError>
  where
    F: FnOnce() + Send + 'static,
  {
    Executor::register_on_termination(&self.executor, callback)
  }

  /// Returns whether the system has been terminated.
  pub fn is_terminated(&self) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_terminated())
  }

  /// Returns the shard key, which tells this system from any other.
  ///
  /// A waiting `ask` uses the same identity, taken from the recipient handle,
  /// to find the step that drives this system.
  pub fn shard_key(&self) -> usize {
    Executor::lend(&self.executor, |executor| executor.system_key())
  }

  /// Returns the event sink the system publishes to, if one was installed.
  ///
  /// The test kit reads it back to arm an `EventFilter` for the duration of an
  /// `intercept`.
  pub fn event_sink(&self) -> Option<Arc<dyn EventSink>> {
    Executor::lend(&self.executor, |executor| executor.event_sink())
  }
}

impl Drop for ActorSystem {
  fn drop(&mut self) {
    let ExtensionAccess::Owner(extensions) = &self.extensions else {
      return;
    };
    let executor = Arc::clone(&self.executor);
    execution_host::settle_unwind(
      || self.end_on_drop(extensions),
      || {
        executor.abandon();
        Executor::lend(&executor, |_| ());
        executor.clear_self_keep_alive();
        executor.release_waiting_work();
      },
    );
  }
}

impl fmt::Debug for ActorSystem {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ActorSystem").field("name", &self.name).field("terminated", &self.is_terminated()).finish()
  }
}
