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

//! The stream supervisor a materializer runs its stages under (`Materializer.supervisor`,
//! `ActorMaterializerImpl.scala:73-81,196-251`).

use alloc::{format, string::String};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deploy, LocalScope};
use fraktor_actor_kernel::kernel::actor::error::{ActorCreationError, FunctionRefError};
use fraktor_actor_kernel::kernel::actor::extension::ExtensionCreationTimeout;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::FunctionRef;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::INTERNAL_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::sync::SharedU64;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::execution_host;
use portable_atomic::{AtomicBool, Ordering};

use super::{
  AbortHook, IgnoredControl, StageActorError, SupervisorAborts, UnstartedInterpreterSlot, UnstartedSupervisorGuard,
};
use crate::{
  async_time::SharedClock,
  kernel::{
    attributes::{Attributes, DispatcherAttribute},
    error::{MaterializerError, StreamError},
    fusing::{ActorGraphInterpreter, ActorGraphInterpreterCommand, GraphInterpreterShell},
    materializer::{MaterializerPromise, MaterializerSettings, RetainedRegistry},
    sync::{Arc, LockCell},
  },
};

#[cfg(test)]
#[path = "stream_supervisor_test.rs"]
mod tests;

/// `pekko.stream.materializer.stage-actor-drain-batch` (`reference.conf:91`).
const DEFAULT_DRAIN_BATCH: usize = 16;

/// How long a caller that waits for the supervisor's answer sleeps before it looks at the cell itself.
const CELL_POLL: Duration = Duration::from_millis(1);

static SUPERVISOR_COUNTER: SharedU64 = SharedU64::new(0);

/// The supervisor actor of a materializer: island actors are spawned as its children with
/// [`SupervisorStrategy::stopping_strategy`], stage actors are function references on its cell,
/// and its system's event stream receives their warnings.
#[derive(Clone)]
pub struct StreamSupervisor {
  system: WeakActorSystem,
  actor: ActorRef,
  event_stream: EventStream,
  task_executor: Arc<dyn TaskExecutor>,
  stage_errors_default_log_level: LogLevel,
  clock: Option<SharedClock>,
  drain_batch: usize,
  aborts: Arc<LockCell<SupervisorAborts>>,
  have_shut_down: Arc<AtomicBool>,
  flow_counter: Arc<SharedU64>,
  retained_registry: Arc<RetainedRegistry>,
}

impl StreamSupervisor {
  /// Returns the next unique supervisor actor name (`StreamSupervisor-N`,
  /// `ActorMaterializerImpl.scala:201-203`).
  #[must_use]
  pub fn next_name() -> String {
    format!("StreamSupervisor-{}", SUPERVISOR_COUNTER.fetch_add(1, Ordering::Relaxed))
  }

  /// Starts the supervisor actor below `/system` of `system` with default attributes.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, for example once it
  /// terminated.
  pub fn start(system: &ActorSystem) -> Result<Self, ActorCreationError> {
    Self::start_with_attributes(system, &Attributes::defaults())
  }

  /// Starts the supervisor actor below `/system` of `system` using the dispatcher from `attributes`
  /// and [`DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME`]
  /// (`ActorMaterializerImpl.scala:197-200`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor or rejects its dispatcher
  /// or mailbox configuration.
  pub fn start_with_attributes(system: &ActorSystem, attributes: &Attributes) -> Result<Self, ActorCreationError> {
    let stage_errors_default_log_level = Self::resolve_stage_errors_default_log_level(system.setup());
    let weak = system.downgrade();
    let aborts = Arc::new(LockCell::new(SupervisorAborts::new()));
    let have_shut_down = Arc::new(AtomicBool::new(false));
    let retained_registry = Arc::new(RetainedRegistry::new());
    let props = Self::supervisor_props(attributes, aborts.clone(), have_shut_down.clone(), retained_registry.clone());
    let actor = weak.system_actor_of(props, Self::next_name().as_str())?;
    let clock = system.monotonic_clock().map(SharedClock::new);
    Ok(Self {
      system: weak,
      actor,
      event_stream: system.event_stream(),
      task_executor: system.execution_context(),
      stage_errors_default_log_level,
      clock,
      drain_batch: DEFAULT_DRAIN_BATCH,
      aborts,
      have_shut_down,
      flow_counter: Arc::new(SharedU64::new(0)),
      retained_registry,
    })
  }

  /// Attaches the supervisor actor to `guardian` (`/system/Materializers`) without waiting for
  /// it, for systems in which nobody but the caller could run the guardian (#3022).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `guardian` refuses the child actor or rejects its
  /// dispatcher or mailbox configuration.
  pub(crate) fn start_under_guardian(
    system: &WeakActorSystem,
    guardian: &ActorRef,
    attributes: &Attributes,
  ) -> Result<Self, ActorCreationError> {
    let stage_errors_default_log_level =
      system.read_setup(Self::resolve_stage_errors_default_log_level).unwrap_or(LogLevel::Error);
    let aborts = Arc::new(LockCell::new(SupervisorAborts::new()));
    let have_shut_down = Arc::new(AtomicBool::new(false));
    let retained_registry = Arc::new(RetainedRegistry::new());
    let props = Self::supervisor_props(attributes, aborts.clone(), have_shut_down.clone(), retained_registry.clone());
    let actor = system.try_spawn_child(
      guardian,
      props,
      Some(Self::next_name().as_str()),
      SupervisorStrategy::default_strategy(),
    )?;
    let event_stream = system.event_stream().unwrap_or_else(|| EventStream::new(system.clone(), false));
    let task_executor = system.default_task_executor();
    let clock = system.monotonic_clock().map(SharedClock::new);
    Ok(Self {
      system: system.clone(),
      actor,
      event_stream,
      task_executor,
      stage_errors_default_log_level,
      clock,
      drain_batch: DEFAULT_DRAIN_BATCH,
      aborts,
      have_shut_down,
      flow_counter: Arc::new(SharedU64::new(0)),
      retained_registry,
    })
  }

  /// Starts the supervisor actor as a child of the actor owning `context`
  /// (`PhasedFusingActorMaterializer.scala:111-133`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `context` refuses the child actor or rejects its
  /// dispatcher or mailbox configuration.
  pub fn start_in_context(
    context: &mut ActorContext<'_>,
    attributes: &Attributes,
    have_shut_down: Arc<AtomicBool>,
  ) -> Result<Self, ActorCreationError> {
    let weak = context.system();
    let stage_errors_default_log_level =
      weak.read_setup(Self::resolve_stage_errors_default_log_level).unwrap_or(LogLevel::Error);
    let aborts = Arc::new(LockCell::new(SupervisorAborts::new()));
    let retained_registry = Arc::new(RetainedRegistry::new());
    let props = Self::supervisor_props(attributes, aborts.clone(), have_shut_down.clone(), retained_registry.clone());
    let actor = context.actor_of(props, Self::next_name().as_str())?;
    let event_stream =
      context.event_stream().or_else(|| weak.event_stream()).unwrap_or_else(|| EventStream::new(weak.clone(), false));
    let task_executor = weak.default_task_executor();
    let clock = weak.monotonic_clock().map(SharedClock::new);
    Ok(Self {
      system: weak,
      actor,
      event_stream,
      task_executor,
      stage_errors_default_log_level,
      clock,
      drain_batch: DEFAULT_DRAIN_BATCH,
      aborts,
      have_shut_down,
      flow_counter: Arc::new(SharedU64::new(0)),
      retained_registry,
    })
  }

  fn resolve_stage_errors_default_log_level(setup: &ActorSystemSetup) -> LogLevel {
    setup.get::<MaterializerSettings>().copied().unwrap_or_default().stage_errors_default_log_level()
  }

  fn supervisor_props(
    attributes: &Attributes,
    aborts: Arc<LockCell<SupervisorAborts>>,
    have_shut_down: Arc<AtomicBool>,
    retained_registry: Arc<RetainedRegistry>,
  ) -> Props {
    let dispatcher = attributes
      .get::<DispatcherAttribute>()
      .map_or(DispatcherAttribute::DEFAULT_DISPATCHER, DispatcherAttribute::dispatcher);
    let guard = UnstartedSupervisorGuard::new(String::from(dispatcher), aborts, have_shut_down, retained_registry);
    let local_deploy = Deploy { scope: LocalScope.into(), ..Deploy::default() };
    Props::new(move || guard.start_actor())
      .with_replaced_deploy(&local_deploy)
      .with_dispatcher(dispatcher)
      .with_mailbox(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME)
  }

  /// Returns a supervisor whose stage actors drain at most `batch` messages per turn
  /// (`stage-actor-drain-batch`, bounded to at least 1).
  #[must_use]
  pub fn with_drain_batch(mut self, batch: usize) -> Self {
    self.drain_batch = batch.max(1);
    self
  }

  /// Returns the supervisor's actor (`Materializer.supervisor`).
  #[must_use]
  pub const fn actor_ref(&self) -> &ActorRef {
    &self.actor
  }

  /// Returns the system the supervisor runs in.
  #[must_use]
  pub const fn system(&self) -> &WeakActorSystem {
    &self.system
  }

  /// Returns the system's event stream.
  #[must_use]
  pub const fn event_stream(&self) -> &EventStream {
    &self.event_stream
  }

  /// Returns the system's dispatcher-backed task executor for detached futures.
  #[must_use]
  pub(crate) fn task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.task_executor)
  }

  /// Returns the configured `pekko.stream.materializer.stage-errors-default-log-level`.
  #[must_use]
  pub const fn stage_errors_default_log_level(&self) -> LogLevel {
    self.stage_errors_default_log_level
  }

  /// Returns the system's monotonic clock for stage timers, when available.
  #[must_use]
  pub fn clock(&self) -> Option<SharedClock> {
    self.clock.clone()
  }

  /// Returns the shared shutdown flag set when the supervisor stops (`ActorMaterializerImpl.scala:250`).
  #[must_use]
  pub const fn have_shut_down(&self) -> &Arc<AtomicBool> {
    &self.have_shut_down
  }

  /// Returns the shared flow sequence counter for child island actor names (`FlowNames`,
  /// `ActorMaterializerImpl.scala:185-190`).
  #[must_use]
  pub(crate) fn flow_counter(&self) -> Arc<SharedU64> {
    self.flow_counter.clone()
  }

  /// Returns the shared boundary retention registry tied to this supervisor's lifecycle
  /// (`PhasedFusingActorMaterializer.scala:411-414`).
  #[must_use]
  pub(crate) fn retained_registry(&self) -> Arc<RetainedRegistry> {
    self.retained_registry.clone()
  }

  /// Spawns a child actor directly under this supervisor using
  /// [`SupervisorStrategy::stopping_strategy`] (`ExtendedActorMaterializer.actorOf`,
  /// `ActorMaterializerImpl.scala:73-81`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the supervisor is stopping or terminated, when `name` is
  /// invalid or already taken, or when the configuration is refused.
  pub fn actor_of(&self, props: Props, name: &str) -> Result<ActorRef, ActorCreationError> {
    self.system.try_spawn_child(&self.actor, props, Some(name), SupervisorStrategy::stopping_strategy())
  }

  /// Returns the path that a child island actor named `name` has below this supervisor.
  pub(crate) fn interpreter_path(&self, name: &str) -> String {
    format!("{}/{name}", self.actor.path())
  }

  /// Spawns an [`ActorGraphInterpreter`] island actor named `name` as a child of this supervisor
  /// (`PhasedFusingActorMaterializer.scala:829-875`).
  ///
  /// Uses [`UnstartedInterpreterSlot`] so that if spawning fails or the supervisor terminates
  /// before `Supervise` runs (`abort_unstarted_child`), dropping the unstarted cell still invokes
  /// [`ActorGraphInterpreter::tear_down`].
  pub(crate) fn spawn_interpreter(
    &self,
    name: &str,
    mut actor: ActorGraphInterpreter,
  ) -> Result<ActorRef, StreamError> {
    if self.actor.is_terminated() || self.have_shut_down.load(Ordering::Acquire) {
      actor.tear_down();
      return Err(StreamError::from_error(MaterializerError::ShutDown));
    }
    let dispatcher = String::from(actor.dispatcher());
    self.system.register_dead_letter_suppression::<ActorGraphInterpreterCommand>();
    let slot = Arc::new(UnstartedInterpreterSlot::new(actor));
    let props = Props::new(move || {
      slot.take().unwrap_or_else(|| {
        ActorGraphInterpreter::new(DispatcherAttribute::DEFAULT_DISPATCHER, 1, GraphInterpreterShell::new(0, "empty"))
      })
    })
    .with_dispatcher(&dispatcher)
    .with_mailbox(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME);
    self.actor_of(props, name).map_err(StreamError::from_error)
  }

  pub(crate) const fn drain_batch(&self) -> usize {
    self.drain_batch
  }

  /// Waits until the supervisor has its cell (`StageActor.localCell`, `GraphStage.scala:315-336`).
  ///
  /// It asks the supervisor to identify itself, and blocks up to the creation timeout of the actor system.
  /// A parent that ends on its thread before it starts the supervisor changes nothing: the question stays
  /// in the `UnstartedCell` (`RepointableActorRef.scala:259-281`), and the caller gives up at the limit.
  ///
  /// `no_std` constraint: on a host without threads, or in a system that is driven by hand, no other
  /// thread can run the parent while the caller waits. So the caller runs it here first (#2773), and a
  /// supervisor that has ended without a cell is refused at once, because a wait could not change that.
  fn await_cell(&self) -> Result<(), StreamError> {
    if self.system.drive_until_started(&self.actor) {
      return Ok(());
    }
    if self.system.event_stream().is_none() {
      // Nothing of the system is left, not even its settings.
      return Err(StreamError::from_error(MaterializerError::ShutDown));
    }
    // The parent of a supervisor without a cell is `/system` or a guardian on the same dispatcher.
    let parent_has_thread = self.system.dispatcher_has_executor(INTERNAL_DISPATCHER_ID);
    let never_starts = || !parent_has_thread && self.actor.is_terminated();
    if never_starts() {
      return Err(self.without_cell());
    }
    let Some(answered) = MaterializerPromise::new() else {
      return Err(self.without_cell());
    };
    let timeout = self
      .system
      .read_setup(|setup| setup.get::<ExtensionCreationTimeout>().copied())
      .flatten()
      .unwrap_or_default()
      .duration();
    let host = execution_host();
    let begun = host.wait_time().unwrap_or_default();
    let answer = Arc::clone(&answered);
    let question = Identify::new(Option::<()>::None);
    self.actor.ask_with_timeout(question, Timeout::new(timeout)).into_on_complete(move |_| answer.complete(()));
    loop {
      // The answer only ends the sleep early. What counts is the cell.
      answered.await_started(timeout.min(CELL_POLL));
      // Another caller may drive the system by hand, and nobody then runs the answer.
      if self.system.drive_until_started(&self.actor) {
        return Ok(());
      }
      if never_starts() {
        return Err(self.without_cell());
      }
      if host.wait_time().unwrap_or(Duration::MAX).saturating_sub(begun) >= timeout {
        return Err(StreamError::from_error(StageActorError::SupervisorTimedOut(timeout)));
      }
    }
  }

  /// Why a supervisor without a cell hosts no stage where nobody can wait for it: it has ended before it
  /// started, or its parent has not started it yet.
  fn without_cell(&self) -> StreamError {
    if self.actor.is_terminated() {
      StreamError::from_error(MaterializerError::ShutDown)
    } else {
      StreamError::from_error(StageActorError::SupervisorNotStarted)
    }
  }

  /// Registers the stage reference on the supervisor's cell, once it has one and while that cell
  /// admits new references.
  pub(crate) fn try_register_function_ref(
    &self,
    kind: &'static str,
    name: &str,
    deliver: impl Fn(ActorRef, Message) + Send + Sync + 'static,
  ) -> Result<FunctionRef, StreamError> {
    self.await_cell()?;
    let event_stream = self.event_stream.clone();
    let dead_letters = self.actor.provider_dead_letters().unwrap_or_else(|| self.actor.no_sender());
    let path = Arc::new(LockCell::new(String::new()));
    let own_path = path.clone();
    let handler = move |sender: Option<&ActorRef>, message: Message| {
      if let Some(control) = IgnoredControl::of(&message) {
        let path = own_path.with(|path| path.clone());
        Self::warn_ignored_control(&event_stream, kind, control, &path);
        return;
      }
      let sender = sender.cloned().unwrap_or_else(|| dead_letters.clone());
      deliver(sender, message);
    };
    let function_ref =
      self.system.try_add_function_ref(&self.actor, name, handler).map_err(|refused| match refused {
        | FunctionRefError::Ended { .. } => StreamError::from_error(MaterializerError::ShutDown),
        | FunctionRefError::NoCell { .. } | FunctionRefError::NotAnActor { .. } => self.without_cell(),
      })?;
    let text = format!("{}", function_ref.path());
    path.with(|slot| *slot = text);
    Ok(function_ref)
  }

  /// Keeps `hook` until the supervisor's actor stops, and runs it at once when the stop already
  /// ran. Returns the key to release it with, or `None` when it ran.
  pub(crate) fn hold_abort(&self, hook: AbortHook) -> Option<u64> {
    match self.aborts.with(|aborts| aborts.hold(hook)) {
      | Ok(id) => Some(id),
      | Err(hook) => {
        hook();
        None
      },
    }
  }

  /// Drops the hook of an interpreter that stopped before the supervisor.
  pub(crate) fn release_abort(&self, id: u64) {
    let released = self.aborts.with(|aborts| aborts.release(id));
    drop(released);
  }

  /// Removes a function reference registered by this supervisor.
  pub(crate) fn remove_function_ref(&self, target: &FunctionRef) {
    self.system.remove_function_ref(&self.actor, target);
  }

  /// Logs the warning that a `PoisonPill` or `Kill` to a function reference is ignored
  /// (`GraphStage.scala:262-268`, `ActorRefSource.scala:79-84`).
  fn warn_ignored_control(event_stream: &EventStream, kind: &str, message_type: &str, path: &str) {
    let publisher = LogPublisher::new(event_stream, path, LogClass::new(0));
    publisher.log(
      LogLevel::Warning,
      "{} message sent to {}({}) will be ignored, since it is not a real Actor. Use a custom message type to \
       communicate with it instead.",
      &[message_type, kind, path],
    );
  }
}
