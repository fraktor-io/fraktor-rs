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

//! The stream supervisor a materializer runs its stages under (`Materializer.supervisor`).

use alloc::{boxed::Box, format, string::String};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_actor_kernel::kernel::actor::FunctionRef;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::sync::SharedU64;
use portable_atomic::Ordering;

use super::{AbortHook, IgnoredControl, StreamSupervisorActor, SupervisorAborts};
use crate::{
  async_time::SharedClock,
  kernel::{
    attributes::DispatcherAttribute,
    error::StreamError,
    fusing::{ActorGraphInterpreter, ActorGraphInterpreterCommand, GraphInterpreterShell},
    sync::{Arc, LockCell},
  },
};

/// `pekko.stream.materializer.stage-actor-drain-batch` (`reference.conf:91`).
const DEFAULT_DRAIN_BATCH: usize = 16;

static SUPERVISOR_COUNTER: SharedU64 = SharedU64::new(0);
static INTERPRETER_COUNTER: SharedU64 = SharedU64::new(0);

/// The supervisor actor of a materializer: stage actors are function references on its cell, and
/// its system's event stream receives their warnings.
#[derive(Clone)]
pub struct StreamSupervisor {
  system: WeakActorSystem,
  actor: ActorRef,
  event_stream: EventStream,
  clock: Option<SharedClock>,
  drain_batch: usize,
  aborts: Arc<LockCell<SupervisorAborts>>,
}

impl StreamSupervisor {
  /// Starts the supervisor actor below `/system` of `system`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, for example once it
  /// terminated.
  pub fn start(system: &ActorSystem) -> Result<Self, ActorCreationError> {
    let weak = system.downgrade();
    let index = SUPERVISOR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let aborts = Arc::new(LockCell::new(SupervisorAborts::new()));
    let actor_aborts = aborts.clone();
    let actor = weak.system_actor_of(
      Props::new(move || StreamSupervisorActor::new(actor_aborts.clone())),
      format!("StreamSupervisor-{index}").as_str(),
    )?;
    let clock = system.monotonic_clock().map(SharedClock::new);
    Ok(Self {
      system: weak,
      actor,
      event_stream: system.event_stream(),
      clock,
      drain_batch: DEFAULT_DRAIN_BATCH,
      aborts,
    })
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

  /// Returns the system's monotonic clock for stage timers, when available.
  #[must_use]
  pub fn clock(&self) -> Option<SharedClock> {
    self.clock.clone()
  }

  /// Returns a new name for an island actor, which [`Self::spawn_interpreter`] takes.
  pub(crate) fn next_interpreter_name() -> String {
    format!("ActorGraphInterpreter-{}", INTERPRETER_COUNTER.fetch_add(1, Ordering::Relaxed))
  }

  /// Returns the path that the island actor named `name` has once it is spawned: it starts beside
  /// this supervisor, below `/system`.
  pub(crate) fn interpreter_path(&self, name: &str) -> String {
    format!("{}/{name}", self.actor.path().parent())
  }

  /// Spawns an [`ActorGraphInterpreter`] island actor named `name` and supervised by this stream supervisor
  /// (`PhasedFusingActorMaterializer.scala:829-875`) and returns it with the key of its shutdown
  /// hook. Fails when the supervisor stopped before it could take ownership of the island: its
  /// stop already sent the island `Shutdown`.
  pub(crate) fn spawn_interpreter(
    &self,
    name: &str,
    actor: ActorGraphInterpreter,
  ) -> Result<(ActorRef, u64), StreamError> {
    let dispatcher =
      (actor.dispatcher() != DispatcherAttribute::DEFAULT_DISPATCHER).then(|| String::from(actor.dispatcher()));
    let slot = Arc::new(LockCell::new(Some(actor)));
    let spawned = self.spawn_interpreter_actor(name, slot.clone(), dispatcher.as_deref());
    if spawned.is_err() {
      if let Some(mut unstarted) = slot.with(Option::take) {
        unstarted.tear_down();
      }
    }
    let actor_ref = spawned?;
    let stop_ref = actor_ref.clone();
    let abort_id = self.hold_abort(Box::new(move || {
      stop_ref.tell(ActorGraphInterpreterCommand::Shutdown, stop_ref.no_sender());
    }));
    let abort_id = abort_id.ok_or_else(|| {
      StreamError::from_message("IllegalStateException: StreamSupervisor stopped before it owned the interpreter")
    })?;
    Ok((actor_ref, abort_id))
  }

  fn spawn_interpreter_actor(
    &self,
    name: &str,
    slot: Arc<LockCell<Option<ActorGraphInterpreter>>>,
    dispatcher: Option<&str>,
  ) -> Result<ActorRef, StreamError> {
    if self.actor.is_terminated() {
      return Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
    }
    let mut props = Props::new(move || {
      let maybe_actor = slot.with(Option::take);
      maybe_actor.unwrap_or_else(|| ActorGraphInterpreter::new("default", 1, GraphInterpreterShell::new(0, "empty")))
    });
    if let Some(dispatcher) = dispatcher {
      props = props.with_dispatcher(dispatcher);
    }
    self.system.system_actor_of(props, name).map_err(StreamError::from_error)
  }

  pub(crate) const fn drain_batch(&self) -> usize {
    self.drain_batch
  }

  /// Registers the stage reference while the supervisor's cell admits new references.
  pub(crate) fn try_register_function_ref(
    &self,
    kind: &'static str,
    name: &str,
    deliver: impl Fn(ActorRef, Message) + Send + Sync + 'static,
  ) -> Result<FunctionRef, StreamError> {
    let event_stream = self.event_stream.clone();
    let no_sender = self.actor.no_sender();
    let path = Arc::new(LockCell::new(String::new()));
    let own_path = path.clone();
    let handler = move |sender: Option<&ActorRef>, message: Message| {
      if let Some(control) = IgnoredControl::of(&message) {
        let path = own_path.with(|path| path.clone());
        Self::warn_ignored_control(&event_stream, kind, control, &path);
        return;
      }
      let sender = sender.cloned().unwrap_or_else(|| no_sender.clone());
      deliver(sender, message);
    };
    let function_ref = self
      .system
      .try_add_function_ref(&self.actor, name, handler)
      .ok_or_else(|| StreamError::from_message("IllegalStateException: Materializer has been shut down"))?;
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
