// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed actor test kit.

use std::{
  fmt::Debug,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    dead_letter::DeadLetter as ClassicDeadLetter,
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause, FailureDescriptions},
    Dropped as ClassicDropped, UnhandledMessage as ClassicUnhandledMessage,
  },
  event::EventClass,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  eventstream::{DeadLetter, Dropped, UnhandledMessage},
  props::Props,
};

use crate::{
  actor_test_kit::{EventStreamBridge, TestKitCommand},
  system_driver::SystemDriver,
  system_name_scrubbing::scrub_actor_system_name,
  test_exception::TestException,
  test_kit_settings::TestKitSettings,
  test_probe::TestProbe,
};

/// A test kit that runs typed actors in an actor system of its own.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit`. The
/// system's guardian is the test kit's guardian, which spawns and stops the
/// actors under test as the test asks. The test kit waits for the guardian
/// by delivering the system's messages on the test thread.
pub struct ActorTestKit {
  system: ActorSystem<TestKitCommand>,
  driver: SystemDriver,
  settings: TestKitSettings,
}

impl ActorTestKit {
  /// Creates a test kit whose system is named after `name`, with the
  /// package name dropped and the invalid characters replaced, so that
  /// `"scala.collection.immutable.Vector"` names it `Vector`.
  ///
  /// Mirrors `ActorTestKit(name)`, which scrubs `name` with
  /// `TestKitUtils.scrubActorSystemName`.
  ///
  /// # Panics
  ///
  /// Panics when the scrubbed name is not a valid system name: when it is
  /// empty or starts with `-` or `_`.
  pub fn new(name: &str) -> Self {
    Self::with_settings(name, TestKitSettings::new())
  }

  /// Creates a test kit as [`Self::new`] does, waiting with `settings`.
  ///
  /// Mirrors `ActorTestKit(name, config, settings)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  pub fn with_settings(name: &str, settings: TestKitSettings) -> Self {
    Self::with_setup_and_settings(name, ActorSystemSetup::empty(), settings)
  }

  /// Creates a test kit as [`Self::new`] does, whose system is configured by
  /// `setup`.
  ///
  /// Mirrors `ActorTestKit(name, customConfig)`. The port has no HOCON
  /// configuration: the typed setups of `setup` stand for the custom
  /// configuration.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  pub fn with_setup(name: &str, setup: ActorSystemSetup) -> Self {
    Self::with_setup_and_settings(name, setup, TestKitSettings::new())
  }

  /// Creates a test kit as [`Self::with_setup`] does, waiting with
  /// `settings`.
  ///
  /// Mirrors `ActorTestKit(name, customConfig, settings)`. Every test kit's
  /// system describes a [`TestException`] panic by its message and its
  /// type, as Pekko logs the `getMessage` and the class of the exception
  /// (`FaultHandling.scala:404-412`): the kit adds it to the
  /// [`FailureDescriptions`] of `setup`, keeping the types `setup` lists.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  pub fn with_setup_and_settings(name: &str, setup: ActorSystemSetup, settings: TestKitSettings) -> Self {
    let name = scrub_actor_system_name(name);
    let descriptions = setup.get::<FailureDescriptions>().cloned().unwrap_or_default().with::<TestException>();
    let setup = setup.with_setup(descriptions);
    let system = ActorSystem::with_setup(TestKitCommand::guardian(), &name, Arc::new(ChannelBoundary::new()), setup);
    attach_wait_driver(system.classic());
    let driver = SystemDriver::new(system.classic().downgrade());
    Self { system, driver, settings }
  }

  /// Creates a test kit from an existing typed actor system whose guardian
  /// runs [`TestKitCommand::guardian`].
  ///
  /// Mirrors `ActorTestKit(system)`.
  #[must_use]
  pub fn from_system(system: ActorSystem<TestKitCommand>) -> Self {
    Self::from_system_with_settings(system, TestKitSettings::new())
  }

  /// Creates a test kit from an existing typed actor system, waiting with
  /// `settings`.
  ///
  /// Mirrors `ActorTestKit(system, settings)`.
  #[must_use]
  pub fn from_system_with_settings(system: ActorSystem<TestKitCommand>, settings: TestKitSettings) -> Self {
    attach_wait_driver(system.classic());
    let driver = SystemDriver::new(system.classic().downgrade());
    Self { system, driver, settings }
  }

  /// Returns the system of the test kit.
  ///
  /// Mirrors `ActorTestKit.system`.
  pub fn system(&self) -> &ActorSystem<TestKitCommand> {
    &self.system
  }

  /// Returns a mutable reference to the system of the test kit.
  pub fn system_mut(&mut self) -> &mut ActorSystem<TestKitCommand> {
    &mut self.system
  }

  /// Returns the settings the test kit waits with.
  ///
  /// Mirrors `ActorTestKit.testKitSettings`.
  pub fn test_kit_settings(&self) -> TestKitSettings {
    self.settings
  }

  /// Spawns an actor that runs `behavior`, under a name the guardian
  /// generates, and returns its reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior)`.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn<T: Send + 'static>(&self, behavior: Behavior<T>) -> ActorRef<T> {
    self.spawn_with_props(behavior, Props::empty())
  }

  /// Spawns an actor that runs `behavior` with `props`, under a name the
  /// guardian generates, and returns its reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, props)`. When the spawn fails,
  /// such as for a dispatcher that is not configured, the guardian logs the
  /// error `Spawn failed, props [...]` and answers a stopped actor.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_with_props<T: Send + 'static>(&self, behavior: Behavior<T>, props: impl Into<Props>) -> ActorRef<T> {
    let props = props.into();
    self.spawn_with(props.clone(), move |context| context.spawn_anonymous_with_props(behavior, props))
  }

  /// Spawns an actor named `name` that runs `behavior`, and returns its
  /// reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, name)`.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_named<T: Send + 'static>(&self, behavior: Behavior<T>, name: &str) -> ActorRef<T> {
    self.spawn_named_with_props(behavior, name, Props::empty())
  }

  /// Spawns an actor named `name` that runs `behavior` with `props`, and
  /// returns its reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, name, props)`. A failed spawn is
  /// logged and answered as [`Self::spawn_with_props`] does.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_named_with_props<T: Send + 'static>(
    &self,
    behavior: Behavior<T>,
    name: &str,
    props: impl Into<Props>,
  ) -> ActorRef<T> {
    let name = name.to_owned();
    let props = props.into();
    self.spawn_with(props.clone(), move |context| context.spawn_with_props(behavior, &name, props))
  }

  /// Stops `actor`, a child of the guardian, and waits for the default
  /// timeout for it to stop.
  ///
  /// Mirrors `ActorTestKit.stop(ref)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor has not stopped in time.
  pub fn stop<T: 'static>(&self, actor: &ActorRef<T>) {
    self.stop_within(actor, self.settings.default_timeout());
  }

  /// Stops `actor`, a child of the guardian, and waits for at most `max` for
  /// it to stop.
  ///
  /// Mirrors `ActorTestKit.stop(ref, max)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor has not stopped in time.
  pub fn stop_within<T: 'static>(&self, actor: &ActorRef<T>, max: Duration) {
    let stopped = Arc::new(AtomicBool::new(false));
    let answer = Arc::clone(&stopped);
    let target = actor.to_nothing();
    self.system.tell(TestKitCommand::new(move |context: &mut dyn ActorContext<TestKitCommand>| {
      let stopped = TestKitCommand::new(move |_| answer.store(true, Ordering::Release));
      context.watch_with(&target, stopped);
      context.stop(&target);
    }));
    assert!(
      self.driver.run_until(max, || stopped.load(Ordering::Acquire)),
      "timeout ({max:?}) during stop() waiting for actor [{}] to stop",
      actor.path()
    );
  }

  /// Creates a probe in the test kit's system.
  ///
  /// Mirrors `ActorTestKit.createTestProbe()`.
  pub fn create_test_probe<M: Send + Debug + 'static>(&self) -> TestProbe<M> {
    TestProbe::with_settings(&self.system, "testProbe", self.settings)
  }

  /// Creates a probe in the test kit's system whose actor is named after
  /// `name`.
  ///
  /// Mirrors `ActorTestKit.createTestProbe(name)`.
  pub fn create_test_probe_named<M: Send + Debug + 'static>(&self, name: &str) -> TestProbe<M> {
    TestProbe::with_settings(&self.system, name, self.settings)
  }

  /// Creates a probe subscribed to [`UnhandledMessage`] events of the system's
  /// event stream.
  ///
  /// Mirrors `ActorTestKit.createUnhandledMessageProbe`. Subscription to the
  /// kernel event stream is synchronous, so any unhandled message published
  /// after this call returns is delivered to the probe.
  pub fn create_unhandled_message_probe(&self) -> TestProbe<UnhandledMessage> {
    self.subscribe_event_stream_probe::<ClassicUnhandledMessage, UnhandledMessage>(
      "unhandledMessageProbe",
      UnhandledMessage::from_classic,
    )
  }

  /// Creates a probe subscribed to [`DeadLetter`] events of the system's event
  /// stream.
  ///
  /// Mirrors `ActorTestKit.createDeadLetterProbe`. Subscription to the kernel
  /// event stream is synchronous, so any dead letter published after this call
  /// returns is delivered to the probe.
  pub fn create_dead_letter_probe(&self) -> TestProbe<DeadLetter> {
    self.subscribe_event_stream_probe::<ClassicDeadLetter, DeadLetter>("deadLetterProbe", DeadLetter::from_classic)
  }

  /// Creates a probe subscribed to [`Dropped`] events of the system's event
  /// stream.
  ///
  /// Mirrors `ActorTestKit.createDroppedMessageProbe`. Subscription to the
  /// kernel event stream is synchronous, so any dropped message published after
  /// this call returns is delivered to the probe.
  pub fn create_dropped_message_probe(&self) -> TestProbe<Dropped> {
    self.subscribe_event_stream_probe::<ClassicDropped, Dropped>("droppedMessageProbe", Dropped::from_classic)
  }

  fn subscribe_event_stream_probe<C, M>(
    &self,
    name: &str,
    wrap: impl Fn(C) -> M + Send + Sync + 'static,
  ) -> TestProbe<M>
  where
    C: Clone + Send + Sync + 'static,
    M: Send + Debug + 'static,
  {
    let probe = self.create_test_probe::<M>();
    let bridge_name = EventStreamBridge::<C, M>::next_name(name);
    let props = EventStreamBridge::props(probe.actor_ref().clone(), wrap);
    let bridge = self
      .system
      .classic()
      .downgrade()
      .system_actor_of(props, &bridge_name)
      .unwrap_or_else(|error| panic!("failed to start event stream bridge [{bridge_name}]: {error}"));
    assert!(
      self.system.classic().event_stream().subscribe(Some(bridge), EventClass::of::<C>()),
      "event stream subscription for {bridge_name} must succeed while the test kit is running"
    );
    probe
  }

  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorTestKit.shutdownTestKit()`.
  ///
  /// # Panics
  ///
  /// Panics when the system has not ended within the shutdown timeout, as
  /// `throw-on-shutdown-timeout` is on.
  pub fn shutdown_test_kit(&mut self) {
    let max = self.settings.default_actor_system_shutdown_timeout();
    self.system.terminate();
    let classic = self.system.classic();
    assert!(
      self.driver.run_until(max, || classic.is_terminated()) || !self.settings.throw_on_shutdown_timeout(),
      "Failed to stop [{}] within [{max:?}]",
      self.system.name()
    );
  }

  /// Asks the guardian to spawn with `spawn`, and waits for the reference.
  ///
  /// Mirrors the spawn commands of `ActorTestKitGuardian`: a spawn with
  /// `props` that fails is logged as an error and answers with a stopped
  /// anonymous actor.
  fn spawn_with<T: Send + 'static>(
    &self,
    props: Props,
    spawn: impl FnOnce(&mut dyn ActorContext<TestKitCommand>) -> ActorRef<T> + Send + 'static,
  ) -> ActorRef<T> {
    let spawned: Arc<Mutex<Option<ActorRef<T>>>> = Arc::default();
    let answer = Arc::clone(&spawned);
    self.system.tell(TestKitCommand::new(move |context: &mut dyn ActorContext<TestKitCommand>| {
      let actor = match panic::catch_unwind(AssertUnwindSafe(|| spawn(&mut *context))) {
        | Ok(actor) => actor,
        | Err(payload) => {
          let cause = FailureCause::from(ActorError::from_panic_payload(payload));
          context.log().error_with_cause(&format!("Spawn failed, props [{props:?}]"), cause);
          context.spawn_anonymous(Behaviors::stopped())
        },
      };
      *answer.lock().unwrap_or_else(PoisonError::into_inner) = Some(actor);
    }));
    let max = self.settings.default_timeout();
    let taken = || spawned.lock().unwrap_or_else(PoisonError::into_inner).is_some();
    self.driver.run_until(max, taken);
    let actor = spawned.lock().unwrap_or_else(PoisonError::into_inner).take();
    match actor {
      | Some(actor) => actor,
      | None => panic!("timeout ({max:?}) during spawn waiting for the test kit's guardian"),
    }
  }
}
