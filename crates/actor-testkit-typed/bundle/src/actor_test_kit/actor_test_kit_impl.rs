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
  panic::Location,
  path::Path,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor::adaptor::{attach_wait_driver, ManualRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter as ClassicDeadLetter, DeadLetterSuppression},
  setup::ActorSystemSetup,
  supervision::FailureDescriptions,
  Dropped as ClassicDropped, UnhandledMessage as ClassicUnhandledMessage,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::Behavior,
  context::ActorContext,
  eventstream::{DeadLetter, Dropped, EventStream, UnhandledMessage},
  pattern::AskPattern,
  props::Props,
};

use super::ActorTestKit;
use crate::{
  actor_test_kit::TestKitCommand, system_driver::SystemDriver, system_name_scrubbing::scrub_actor_system_name,
  test_error::TestError, test_kit_settings::TestKitSettings, test_probe::TestProbe, FishingOutcome,
};

#[cfg(test)]
#[path = "actor_test_kit_impl_test.rs"]
mod tests;

static TEST_KIT_GUARDIAN_COUNTER: AtomicUsize = AtomicUsize::new(0);
static SUBSCRIPTION_SENTINEL_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Unique marker published to the typed `EventStream` to verify a probe's
/// subscription before returning it (`ActorTestKit.scala:311-323`).
///
/// It has `DeadLetterSuppression`, as Pekko's `dummyMessage` does
/// (`ActorTestKit.scala:180`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SubscriptionSentinel(u64);

impl DeadLetterSuppression for SubscriptionSentinel {}

impl SubscriptionSentinel {
  fn next() -> Self {
    Self(SUBSCRIPTION_SENTINEL_COUNTER.fetch_add(1, Ordering::Relaxed))
  }
}

impl ActorTestKit<TestKitCommand> {
  /// Creates a test kit whose system is named after the source file of the
  /// caller, so that a test in `tests/ping_spec.rs` names it `ping_spec`.
  ///
  /// Mirrors `ActorTestKit.create()` (`javadsl/ActorTestKit.scala:48-49`),
  /// which names the system after the test class: the first class on the call
  /// stack that is not part of the test kit and not abstract
  /// (`TestKitUtils.scala:35-65`). Rust has no test class, so the file of the
  /// calling test stands for it. A helper that creates the test kit for the
  /// tests of other files passes its own caller on with `#[track_caller]`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  #[track_caller]
  pub fn create() -> Self {
    let file = Path::new(Location::caller().file());
    Self::new(&file.file_stem().unwrap_or_default().to_string_lossy())
  }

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
  /// The system runs on the runtime that `setup` brings. On a `StdRuntimeSetup` or a
  /// `TokioRuntimeSetup` it runs itself, as in Pekko, and the test kit only waits. Without
  /// a runtime in `setup` the test kit adds [`ManualRuntimeSetup`] and drives the system
  /// on the thread of the test while it waits.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  pub fn with_setup(name: &str, setup: impl Into<ActorSystemSetup>) -> Self {
    Self::with_setup_and_settings(name, setup, TestKitSettings::new())
  }

  /// Creates a test kit as [`Self::with_setup`] does, waiting with
  /// `settings`.
  ///
  /// Mirrors `ActorTestKit(name, customConfig, settings)`. Every test kit's
  /// system describes a [`TestError`] panic by its message and its
  /// type, as Pekko logs the `getMessage` and the class of the exception
  /// (`FaultHandling.scala:404-412`): the kit adds it to the
  /// [`FailureDescriptions`] of `setup`, keeping the types `setup` lists.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::new`] does.
  pub fn with_setup_and_settings(name: &str, setup: impl Into<ActorSystemSetup>, settings: TestKitSettings) -> Self {
    let name = scrub_actor_system_name(name);
    let setup = setup.into();
    let setup = if setup.runtime_source().is_none() { setup.with_setup(ManualRuntimeSetup::new()) } else { setup };
    let descriptions = setup.get::<FailureDescriptions>().cloned().unwrap_or_default().with::<TestError>();
    let setup = setup.with_setup(descriptions);
    let system = ActorSystem::create_with_setup(TestKitCommand::guardian(), &name, setup)
      .unwrap_or_else(|error| panic!("the actor system of the test kit failed to start: {error}"));
    attach_wait_driver(system.classic());
    let test_kit_guardian = system.guardian().clone();
    let driver = SystemDriver::new(system.classic().downgrade());
    Self { system, test_kit_guardian, driver, settings }
  }
}

impl<T: Send + 'static> ActorTestKit<T> {
  /// Creates a test kit from any existing typed actor system `ActorSystem<T>`.
  ///
  /// Mirrors `ActorTestKit(system)` (`ActorTestKit.scala:71-80`): spawns a
  /// dedicated `TestKitCommand` system actor (`test`, `test-2`, ...) as the
  /// test kit's guardian so any user guardian protocol `T` is supported.
  ///
  /// # Panics
  ///
  /// Panics when spawning the test kit guardian system actor fails.
  #[must_use]
  pub fn from_system(system: ActorSystem<T>) -> Self {
    Self::from_system_with_settings(system, TestKitSettings::new())
  }

  /// Creates a test kit from any existing typed actor system `ActorSystem<T>`,
  /// waiting with `settings`.
  ///
  /// Mirrors `ActorTestKit(system, settings)` (`ActorTestKit.scala:71-80`).
  ///
  /// # Panics
  ///
  /// Panics when spawning the test kit guardian system actor fails.
  #[must_use]
  pub fn from_system_with_settings(system: ActorSystem<T>, settings: TestKitSettings) -> Self {
    attach_wait_driver(system.classic());
    let guardian_name = match TEST_KIT_GUARDIAN_COUNTER.fetch_add(1, Ordering::Relaxed) + 1 {
      | 1 => "test".to_owned(),
      | n => format!("test-{n}"),
    };
    let test_kit_guardian = system
      .system_actor_of(TestKitCommand::guardian(), &guardian_name)
      .unwrap_or_else(|error| panic!("failed to start test kit guardian [{guardian_name}]: {error}"));
    let driver = SystemDriver::new(system.classic().downgrade());
    Self { system, test_kit_guardian, driver, settings }
  }

  /// Returns the system of the test kit.
  ///
  /// Mirrors `ActorTestKit.system`.
  pub fn system(&self) -> &ActorSystem<T> {
    &self.system
  }

  /// Returns a mutable reference to the system of the test kit.
  pub fn system_mut(&mut self) -> &mut ActorSystem<T> {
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
  /// Mirrors `ActorTestKit.spawn(behavior)` (`ActorTestKit.scala:236-245`).
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn<M: Send + 'static>(&self, behavior: Behavior<M>) -> ActorRef<M> {
    self.spawn_with_props(behavior, Props::empty())
  }

  /// Spawns an actor that runs `behavior` with `props`, under a name the
  /// guardian generates, and returns its reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, props)` (`ActorTestKit.scala:241-245`).
  /// When the spawn fails, such as for a dispatcher that is not configured,
  /// the guardian logs the error `Spawn failed, props [...]` and answers a
  /// stopped actor.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_with_props<M: Send + 'static>(&self, behavior: Behavior<M>, props: impl Into<Props>) -> ActorRef<M> {
    let props = props.into();
    self.spawn_with(props.clone(), move |context| context.spawn_anonymous_with_props(behavior, props))
  }

  /// Spawns an actor named `name` that runs `behavior`, and returns its
  /// reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, name)` (`ActorTestKit.scala:251-252`).
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_named<M: Send + 'static>(&self, behavior: Behavior<M>, name: &str) -> ActorRef<M> {
    self.spawn_named_with_props(behavior, name, Props::empty())
  }

  /// Spawns an actor named `name` that runs `behavior` with `props`, and
  /// returns its reference.
  ///
  /// Mirrors `ActorTestKit.spawn(behavior, name, props)` (`ActorTestKit.scala:258-262`).
  /// A failed spawn is logged and answered as [`Self::spawn_with_props`] does.
  ///
  /// # Panics
  ///
  /// Panics when the guardian does not answer within the default timeout.
  pub fn spawn_named_with_props<M: Send + 'static>(
    &self,
    behavior: Behavior<M>,
    name: &str,
    props: impl Into<Props>,
  ) -> ActorRef<M> {
    let name = name.to_owned();
    let props = props.into();
    self.spawn_with(props.clone(), move |context| context.spawn_with_props(behavior, &name, props))
  }

  /// Stops `actor`, a child of the guardian, and waits for the default
  /// timeout for it to stop.
  ///
  /// Mirrors `ActorTestKit.stop(ref)` (`ActorTestKit.scala:269-277`).
  ///
  /// # Panics
  ///
  /// Panics when the actor has not stopped in time.
  pub fn stop<M: 'static>(&self, actor: &ActorRef<M>) {
    self.stop_within(actor, self.settings.default_timeout());
  }

  /// Stops `actor`, a child of the guardian, and waits for at most `max` for
  /// it to stop.
  ///
  /// Mirrors `ActorTestKit.stop(ref, max)` (`ActorTestKit.scala:269-277`).
  ///
  /// # Panics
  ///
  /// Panics when the actor has not stopped in time.
  pub fn stop_within<M: 'static>(&self, actor: &ActorRef<M>, max: Duration) {
    let target = actor.to_nothing();
    let scheduler = self.system.scheduler();
    let future = AskPattern::ask(&self.test_kit_guardian, max, scheduler.as_ref(), move |reply_to: ActorRef<()>| {
      TestKitCommand::stop(target, reply_to)
    });
    let completed = self.driver.run_until(max, || future.is_completed());
    assert!(
      completed && matches!(future.try_await_result(Duration::ZERO), Ok(())),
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
  /// typed event stream, verifying the subscription before returning.
  ///
  /// Mirrors `ActorTestKit.createUnhandledMessageProbe` (`ActorTestKit.scala:291-319`).
  pub fn create_unhandled_message_probe(&self) -> TestProbe<UnhandledMessage> {
    let dead_letters = self.system.classic().dead_letters();
    self.subscribe_event_bus_and_verify_subscribed(
      move |sentinel| {
        UnhandledMessage::from_classic(ClassicUnhandledMessage::new(
          sentinel,
          dead_letters.clone(),
          dead_letters.clone(),
        ))
      },
      |event, sentinel| event.with_message::<SubscriptionSentinel, _>(|s| *s == sentinel) == Some(true),
    )
  }

  /// Creates a probe subscribed to [`DeadLetter`] events of the system's typed
  /// event stream, verifying the subscription before returning.
  ///
  /// Mirrors `ActorTestKit.createDeadLetterProbe` (`ActorTestKit.scala:296-319`).
  pub fn create_dead_letter_probe(&self) -> TestProbe<DeadLetter> {
    let dead_letters = self.system.classic().dead_letters();
    self.subscribe_event_bus_and_verify_subscribed(
      move |sentinel| {
        DeadLetter::from_classic(ClassicDeadLetter::new(sentinel, dead_letters.clone(), dead_letters.clone()))
      },
      |event, sentinel| event.with_message::<SubscriptionSentinel, _>(|s| *s == sentinel) == Some(true),
    )
  }

  /// Creates a probe subscribed to [`Dropped`] events of the system's typed
  /// event stream, verifying the subscription before returning.
  ///
  /// Mirrors `ActorTestKit.createDroppedMessageProbe` (`ActorTestKit.scala:301-319`).
  pub fn create_dropped_message_probe(&self) -> TestProbe<Dropped> {
    let dead_letters = self.system.classic().dead_letters();
    self.subscribe_event_bus_and_verify_subscribed(
      move |sentinel| {
        Dropped::from_classic(ClassicDropped::new(
          sentinel,
          "no reason",
          Some(dead_letters.clone()),
          dead_letters.clone(),
        ))
      },
      |event, sentinel| event.with_message::<SubscriptionSentinel, _>(|s| *s == sentinel) == Some(true),
    )
  }

  fn subscribe_event_bus_and_verify_subscribed<M>(
    &self,
    create_test_event: impl Fn(SubscriptionSentinel) -> M,
    matches_sentinel: impl Fn(&M, SubscriptionSentinel) -> bool,
  ) -> TestProbe<M>
  where
    M: Clone + Send + Debug + 'static,
  {
    self.system.classic().register_dead_letter_suppression::<SubscriptionSentinel>();
    let probe = self.create_test_probe::<M>();
    self.system.event_stream().tell(EventStream::subscribe(probe.actor_ref().clone()));
    probe.await_assert_default(|| {
      let sentinel = SubscriptionSentinel::next();
      let test_event = create_test_event(sentinel);
      self.system.event_stream().tell(EventStream::publish(test_event));
      drop(probe.fish_for_message(probe.remaining_or_default(), "event stream subscription sentinel", |m| {
        if matches_sentinel(m, sentinel) {
          FishingOutcome::Complete
        } else {
          FishingOutcome::Continue
        }
      }));
    });
    probe
  }

  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorTestKit.shutdownTestKit()` (`TestKitUtils.scala:93-102`).
  ///
  /// # Panics
  ///
  /// Panics when the system has not ended within the shutdown timeout and
  /// `throw-on-shutdown-timeout` is `true`. When `throw-on-shutdown-timeout`
  /// is `false`, prints the timeout failure and actor tree and returns
  /// without panicking. Successful shutdown is silent.
  pub fn shutdown_test_kit(&mut self) {
    self.shutdown_test_kit_with_report(|message| {
      #[expect(
        clippy::print_stdout,
        reason = "Pekko v2.0.0 TestKitUtils.scala:100 prints the shutdown timeout diagnostic to stdout when throw-on-shutdown-timeout is false"
      )]
      {
        println!("{message}");
      }
    });
  }

  fn shutdown_test_kit_with_report(&mut self, mut on_timeout_diagnostic: impl FnMut(&str)) {
    let max = self.settings.default_actor_system_shutdown_timeout();
    self.system.terminate();
    let terminated = self.system.when_terminated();
    if self.driver.run_until(max, || terminated.is_completed()) {
      return;
    }
    let message = self.format_shutdown_timeout_message(max);
    assert!(!self.settings.throw_on_shutdown_timeout(), "{message}");
    on_timeout_diagnostic(&message);
  }

  fn format_shutdown_timeout_message(&self, max: Duration) -> String {
    let classic = self.system.classic();
    let user_guardian = classic.guardian();
    let system_guardian = classic.system_guardian();
    let mut tree = format!(
      "-> / {}\n   |- /user {} [terminated={}]\n   |- /system {} [terminated={}]",
      self.system.path().root(),
      user_guardian.path(),
      classic.is_actor_terminated(&user_guardian),
      system_guardian.path(),
      classic.is_actor_terminated(&system_guardian),
    );
    if *self.test_kit_guardian.path() != user_guardian.path() {
      tree.push_str(&format!(
        "\n   |- /system/{} {}",
        self.test_kit_guardian.path().name(),
        self.test_kit_guardian.path()
      ));
    }
    format!("Failed to stop [{}] within [{max:?}] \n{tree}", self.system.name())
  }

  /// Asks the test kit guardian to spawn with `spawn`, and waits for the
  /// reference via [`AskPattern`].
  ///
  /// Mirrors `ActorTestKit.spawn` (`ActorTestKit.scala:241-262`) and
  /// `ActorTestKitGuardian` (`TestKitUtils.scala:31-70`).
  fn spawn_with<M: Send + 'static>(
    &self,
    props: Props,
    spawn: impl FnOnce(&mut dyn ActorContext<TestKitCommand>) -> ActorRef<M> + Send + 'static,
  ) -> ActorRef<M> {
    let max = self.settings.default_timeout();
    let scheduler = self.system.scheduler();
    let future =
      AskPattern::ask(&self.test_kit_guardian, max, scheduler.as_ref(), move |reply_to: ActorRef<ActorRef<M>>| {
        TestKitCommand::spawn_with(props, spawn, reply_to)
      });
    let completed = self.driver.run_until(max, || future.is_completed());
    if completed {
      if let Ok(actor) = future.try_await_result(Duration::ZERO) {
        return actor;
      }
    }
    panic!("timeout ({max:?}) during spawn waiting for the test kit's guardian")
  }
}
