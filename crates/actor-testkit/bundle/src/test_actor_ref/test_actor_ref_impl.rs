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

//! The handle a test holds on an actor it started.

use core::any::Any;
use core::fmt;
use core::time::Duration;

use std::panic;
use std::thread;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::DispatcherKind;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_port::supervision::RunOutcome;

use super::TestActorRef;
use crate::test_actor_ref::{StartWaitStep, CALLING_THREAD_DISPATCHER_ID};
use crate::DefaultTimeout;

/// How long a read of the underlying actor waits for its probe, the
/// test kit's default timeout, which is what Pekko's `underlyingActor`
/// waits with (`DefaultTimeout`).
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The two shapes a creation reaches this handle through: the system a
/// test owns, which the test thread drives while it waits for the
/// actor to start, and the non-owning handle an actor builds a nested
/// reference from, whose creation cannot drive the system because the
/// actor is running inside it. The ported cases call the openings with
/// both, so the openings accept both through this one face.
pub(super) trait StartSystem {
  /// Returns the non-owning handle the reference keeps.
  fn weak_system(&self) -> WeakActorSystem;
  /// Returns the dead letters handle of the system.
  fn dead_letters_ref(&self) -> ActorRef;
  /// Returns the default timeout to wait for start, or `None` when the
  /// creation runs inside an actor and cannot wait.
  fn start_timeout(&self) -> Option<Duration>;
  /// Returns the user guardian before spawning when available.
  fn guardian_ref(&self) -> Option<ActorRef>;
}

impl StartSystem for &mut ActorSystem {
  fn weak_system(&self) -> WeakActorSystem {
    self.downgrade()
  }

  fn dead_letters_ref(&self) -> ActorRef {
    self.dead_letters()
  }

  fn start_timeout(&self) -> Option<Duration> {
    Some(DefaultTimeout::timeout(self).duration())
  }

  fn guardian_ref(&self) -> Option<ActorRef> {
    Some(self.guardian())
  }
}

impl StartSystem for WeakActorSystem {
  fn weak_system(&self) -> WeakActorSystem {
    self.clone()
  }

  fn dead_letters_ref(&self) -> ActorRef {
    self.dead_letters()
  }

  fn start_timeout(&self) -> Option<Duration> {
    None
  }

  fn guardian_ref(&self) -> Option<ActorRef> {
    None
  }
}

#[allow(private_bounds)]
impl TestActorRef {
  /// Starts the actor `factory` builds below the guardian, under a
  /// generated name.
  ///
  /// Mirrors `TestActorRef(factory)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start, as Pekko's creation throws
  /// the initialization failure instead of handing out a reference.
  pub fn new<F, A>(system: &mut ActorSystem, factory: F) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::from_props(system, Props::new(factory))
  }

  /// Starts the actor `factory` builds below the guardian, under
  /// `name`.
  ///
  /// Mirrors `TestActorRef(factory, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start.
  pub fn with_name<F, A>(system: &mut ActorSystem, factory: F, name: &str) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::from_props_with_name(system, Props::new(factory), name)
  }

  /// Starts the actor `factory` builds as a child of `supervisor`,
  /// under a generated name.
  ///
  /// Mirrors `TestActorRef(factory, supervisor)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start.
  pub fn with_supervisor<F, A>(system: &mut ActorSystem, factory: F, supervisor: &ActorRef) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::from_props_with_supervisor(system, Props::new(factory), supervisor)
  }

  /// Starts the actor `factory` builds as a child of `supervisor`,
  /// under `name`.
  ///
  /// Mirrors `TestActorRef(factory, supervisor, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start.
  pub fn with_supervisor_and_name<F, A>(
    system: &mut ActorSystem,
    factory: F,
    supervisor: &ActorRef,
    name: &str,
  ) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::from_props_with_supervisor_and_name(system, Props::new(factory), supervisor, name)
  }

  /// Starts the actor of `props` below the guardian, under a generated
  /// name. The system may be the one a test owns or the non-owning
  /// handle an actor runs in, which is how an actor builds a nested
  /// reference for a worker it starts.
  ///
  /// Mirrors `TestActorRef(props)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start, or when the creation is
  /// refused, as Pekko's creation throws instead of handing out a
  /// reference.
  pub fn from_props<S>(system: S, props: Props) -> Self
  where
    S: StartSystem,
  {
    let system = UserValue::new(system);
    match Self::start(&*system, UserValue::new(props), None, None) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts the actor of `props` below the guardian, under `name`.
  ///
  /// Mirrors `TestActorRef(props, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start.
  pub fn from_props_with_name<S>(system: S, props: Props, name: &str) -> Result<Self, ActorCreationError>
  where
    S: StartSystem,
  {
    Self::start(&system, UserValue::new(props), None, Some(name))
  }

  /// Starts the actor of `props` as a child of `supervisor`, under a
  /// generated name.
  ///
  /// Mirrors `TestActorRef(props, supervisor)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start, or when the creation is
  /// refused.
  pub fn from_props_with_supervisor<S>(system: S, props: Props, supervisor: &ActorRef) -> Self
  where
    S: StartSystem,
  {
    let system = UserValue::new(system);
    match Self::start(&*system, UserValue::new(props), Some(supervisor), None) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts the actor of `props` as a child of `supervisor`, under
  /// `name`.
  ///
  /// Mirrors `TestActorRef(props, supervisor, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the actor fails to start.
  pub fn from_props_with_supervisor_and_name<S>(
    system: S,
    props: Props,
    supervisor: &ActorRef,
    name: &str,
  ) -> Result<Self, ActorCreationError>
  where
    S: StartSystem,
  {
    Self::start(&system, UserValue::new(props), Some(supervisor), Some(name))
  }

  /// Starts the actor of `props` from inside an actor, under the
  /// supervisor and name given, or below the guardian and under a
  /// generated name when they are omitted.
  ///
  /// Mirrors the same `TestActorRef` openings called with the implicit
  /// `context.system` of a Pekko actor's constructor; the port builds
  /// the nested actor from `pre_start`, where the context exists. The
  /// creation does not wait for the actor to start, because the system
  /// cannot be driven from inside an actor that is running in it.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name, the parent's state,
  /// or the configuration is refused.
  pub fn in_context(
    context: &mut ActorContext<'_>,
    props: Props,
    supervisor: Option<&ActorRef>,
    name: Option<&str>,
  ) -> Result<Self, ActorCreationError> {
    let props = UserValue::new(props);
    let system = context.system();
    let dead_letters = context.dead_letters();
    let props = Self::with_calling_thread(props.into_inner());
    let handle = ActorHandle::new();
    let actor_ref = context.try_spawn_test_actor(supervisor, props, name, handle.clone())?;
    let supervisor = match supervisor {
      | Some(supervisor) => supervisor.clone(),
      | None => context.resolve_actor_ref(&actor_ref.path().parent()),
    };
    let name = actor_ref.path().name().to_string();
    Ok(Self { actor_ref, handle, name, supervisor, system, dead_letters })
  }

  fn start<S>(
    system: &S,
    props: UserValue<Props>,
    supervisor: Option<&ActorRef>,
    name: Option<&str>,
  ) -> Result<Self, ActorCreationError>
  where
    S: StartSystem,
  {
    let weak = system.weak_system();
    let dead_letters = system.dead_letters_ref();
    let supervisor_ref = match supervisor {
      | Some(supervisor) => Some(supervisor.clone()),
      | None => system.guardian_ref(),
    };
    let handle = ActorHandle::new();
    let props = Self::with_calling_thread(props.into_inner());
    let actor_ref = weak.try_spawn_test_actor(supervisor, props, name, handle.clone())?;
    let supervisor = match supervisor_ref {
      | Some(supervisor) => supervisor,
      | None => weak.resolve_actor_ref(&actor_ref.path().parent()),
    };
    let name = actor_ref.path().name().to_string();
    let started = Self { actor_ref, handle, name, supervisor, system: weak, dead_letters };
    if let Some(timeout) = system.start_timeout() {
      started.wait_for_start(timeout);
    }
    Ok(started)
  }

  /// Replaces the recipe's dispatcher with the calling-thread one
  /// when the recipe names none, as Pekko's `TestActorRef` replaces a
  /// `Deploy` with no dispatcher given. A recipe that names one, even
  /// the default dispatcher's own name, keeps it.
  fn with_calling_thread(props: Props) -> Props {
    match props.dispatcher() {
      | Some(_) => props,
      | None => props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
    }
  }

  /// Drives the system until the actor has started or has stopped, or until
  /// `timeout` elapses, mirroring Pekko's `underlyingActor` start wait with
  /// `DefaultTimeout` (`TestActorRef.scala:124-133`).
  ///
  /// # Panics
  ///
  /// Panics when the actor stopped before it started or did not start within
  /// `timeout`.
  fn wait_for_start(&self, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
      // Read `actor_gone` before `has_started`: `has_started` stays `true`
      // after termination, so a worker that starts and stops between the two
      // reads is observed as `Started`, not `FailedToStart`.
      let actor_gone = self.actor_gone();
      let has_started = self.handle.has_started();
      match StartWaitStep::decide(has_started, actor_gone, Instant::now() < deadline, false) {
        | StartWaitStep::Started => return,
        | StartWaitStep::FailedToStart => panic!("the actor at {} failed to start", self.actor_ref.path()),
        | StartWaitStep::TimedOut => panic!("the actor at {} did not start in time", self.actor_ref.path()),
        | StartWaitStep::DriveNonBlocking => {
          if StartWaitStep::should_sleep(self.system.try_run_one()) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            thread::sleep(StartWaitStep::bounded_sleep(remaining, Duration::from_millis(1)));
          }
        },
      }
    }
  }

  /// Returns the handle of the actor this reference wraps.
  pub fn actor_ref(&self) -> ActorRef {
    self.actor_ref.clone()
  }

  /// Sends `message` to the actor, naming `sender` as the sender.
  ///
  /// Mirrors `TestActorRef.!`.
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.actor_ref.tell(message, sender);
  }

  /// Returns the name the actor was started under.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the parent the actor was started under.
  pub fn supervisor(&self) -> ActorRef {
    self.supervisor.clone()
  }

  /// Returns whether the actor has stopped.
  ///
  /// Mirrors `TestActorRef.isTerminated`, which reads `mailbox.isClosed`
  /// without taking a lock.
  pub fn is_terminated(&self) -> bool {
    self.actor_gone()
  }

  /// Runs the actor's behaviour once with `message`, outside its
  /// mailbox, with the dead letters handle as the sender.
  ///
  /// While another thread runs the actor on the calling-thread dispatcher, as
  /// a timer does, the call waits for that run to end.
  ///
  /// Mirrors `TestActorRef.receive(o)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor has stopped or when called from the actor's own
  /// receive handler, which already holds the actor's cell. Panics with
  /// the failure's message when the behaviour fails.
  pub fn receive<M: Any + Send + Sync>(&self, message: M) {
    let sender = self.dead_letters.clone();
    self.receive_with(message, sender);
  }

  /// Runs the actor's behaviour once with `message`, outside its
  /// mailbox, naming `sender` as the sender.
  ///
  /// Mirrors `TestActorRef.receive(o, sender)`.
  ///
  /// # Panics
  ///
  /// Panics under the same conditions as [`receive`](Self::receive),
  /// including reentry from the actor's own receive handler.
  pub fn receive_with_sender<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.receive_with(message, sender);
  }

  fn receive_with<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    // The system guards the message in its turn, until the behaviour takes it.
    let message = UserValue::new(message);
    let outcome = self.system.receive_directly(&self.actor_ref, Message::new(message.into_inner()), sender);
    if let RunOutcome::Failed { message, payload, .. } = outcome {
      // The value that the actor failed with belongs to this call, also while its text goes on as a panic.
      let payload = DropOneByOne(payload);
      if let Some(message) = message {
        panic!("{message}");
      }
      match payload.into_inner() {
        | Some(payload) => panic::resume_unwind(payload),
        | None => panic!("the actor failed without a message"),
      }
    }
  }

  /// Returns a copy of the actor's state of the moment a probe
  /// processed it, of the type the test names.
  ///
  /// Mirrors reading a field off Pekko's `underlyingActor`; the port
  /// does not hand out the actor, so the actor publishes the copy
  /// through `Actor::underlying_snapshot` and the probe takes it in
  /// mailbox order. While the actor waits for its parent's decision on
  /// a failure, the copy is taken off the failed instance at once,
  /// without a probe and without running the parent.
  ///
  /// # Panics
  ///
  /// Panics when the actor has stopped, with Pekko's
  /// `IllegalActorStateException` cause, when the actor publishes no
  /// snapshot or one of another type, and when the probe is not
  /// processed within the default timeout.
  pub fn underlying_snapshot<T: Any + Clone + Send + Sync>(&self) -> T {
    self.sync_with_probe();
    match self.handle.read_snapshot::<T>() {
      | Some(snapshot) => snapshot,
      | None => {
        assert!(
          !self.handle.has_snapshot(),
          "the actor at {} published an underlying snapshot of another type",
          self.actor_ref.path()
        );
        panic!("the actor at {} does not provide an underlying snapshot", self.actor_ref.path());
      },
    }
  }

  /// Returns the receive timeout the actor had when the last probe
  /// was processed, or, while the actor waits for its parent's decision
  /// on a failure, the one it has now.
  ///
  /// Mirrors `underlyingActor.context.receiveTimeout`.
  ///
  /// # Panics
  ///
  /// Panics as [`underlying_snapshot`](Self::underlying_snapshot)
  /// does, apart from the snapshot's own causes.
  pub fn receive_timeout(&self) -> ReceiveTimeoutSetting {
    self.sync_with_probe();
    self.handle.receive_timeout()
  }

  /// Returns the kind of the dispatcher the executor resolved for
  /// the actor at creation.
  ///
  /// Mirrors reading the runtime class of Pekko's
  /// `underlying.dispatcher`; the port has no runtime class, so it
  /// answers with the resolved kind instead.
  pub fn dispatcher_kind(&self) -> Option<DispatcherKind> {
    self.handle.dispatcher_kind()
  }

  /// Registers the wrapped actor as a watcher of `subject` and
  /// returns `subject`.
  ///
  /// Mirrors `TestActorRef.watch`, which calls the cell of the actor on the
  /// thread of the test (`dungeon/DeathWatch.scala:36-50`): the watch is in
  /// place when this method returns, whatever dispatcher the actor has, and
  /// also while the actor handles a message. The actor may call this method
  /// itself.
  ///
  /// # Panics
  ///
  /// Panics with Pekko's `IllegalStateException` text when the actor already
  /// watches `subject` with a message of its own (`watch_with`). The actor goes
  /// on and keeps that watch.
  pub fn watch(&self, subject: &ActorRef) -> ActorRef {
    self.system.watch_directly(&self.actor_ref, subject).unwrap_or_else(|error| panic!("{error}"));
    subject.clone()
  }

  /// Stops the wrapped actor from watching `subject` and returns
  /// `subject`.
  ///
  /// Mirrors `TestActorRef.unwatch`, which calls the cell of the actor as
  /// [`watch`](Self::watch) does (`dungeon/DeathWatch.scala:68-80`).
  pub fn unwatch(&self, subject: &ActorRef) -> ActorRef {
    self.system.unwatch_directly(&self.actor_ref, subject);
    subject.clone()
  }

  /// Reads the actor into its handle: off the retained instance at
  /// once while the actor waits for its parent's decision on a failure,
  /// as Pekko's `underlyingActor` needs no turn of the parent, and
  /// otherwise by sending a probe and driving the system until the
  /// actor has processed it or has stopped.
  ///
  /// # Panics
  ///
  /// Panics when the actor has stopped, before the probe is sent, as
  /// it is sent, or while it is waited for, and when the probe is not
  /// processed within the default timeout.
  fn sync_with_probe(&self) {
    assert!(!self.actor_gone(), "underlying actor is terminated");
    if self.system.read_failed_directly(&self.actor_ref) {
      return;
    }
    let sequence = self.handle.send_read_probe(&self.actor_ref);
    assert!(!self.actor_gone(), "underlying actor is terminated");
    let started = Instant::now();
    while self.handle.processed_sequence() < sequence && !self.actor_gone() {
      assert!(
        started.elapsed() <= PROBE_TIMEOUT,
        "timeout while waiting for the actor at {} to process a probe",
        self.actor_ref.path()
      );
      if !self.system.run_one() {
        thread::sleep(Duration::from_millis(1));
      }
    }
    assert!(!self.actor_gone(), "underlying actor is terminated");
  }

  /// Returns whether the actor is gone, by its handle or by its
  /// mailbox: a system that terminated takes every actor with it and
  /// closes their mailboxes without marking their handles, and an
  /// actor that never started holds no handle mark, so the handle
  /// alone would leave a read after `terminate` waiting out the probe
  /// timeout for a probe that can never be processed. Reading the
  /// mailbox never borrows the system, as Pekko's `isTerminated` reads
  /// `mailbox.isClosed`, so an accessor called from inside an actor,
  /// or from another thread while the system is lent out, still
  /// answers.
  fn actor_gone(&self) -> bool {
    self.handle.is_terminated() || self.actor_ref.is_mailbox_closed()
  }
}

impl fmt::Display for TestActorRef {
  /// Mirrors `TestActorRef.toString`, which is `TestActor[<path>]`.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "TestActor[{}]", self.actor_ref.path())
  }
}
