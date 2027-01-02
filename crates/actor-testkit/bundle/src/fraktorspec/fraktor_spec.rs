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

//! A test base that owns an actor system.

use core::time::Duration;

use std::cell::RefCell;
use std::rc::Rc;
use std::slice;
use std::sync::Arc;
use std::time::Instant;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{SenderThreadTrampoline, UnwindCatcher};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::UserValue;

use crate::event_filter::{install_listener, EventFilter, EventFilterListenerScope, EventSinkRegistry};
use crate::fraktorspec::fraktor_spec_hooks::FraktorSpecHooks;
use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use crate::test_kit::expected_messages::ClassOf;
use crate::test_kit::AutoPilot;
use crate::test_kit::ReceiveWhile;
use crate::test_kit::TestKit;
use crate::test_kit_extension::TestKitSettings;
use crate::test_kit_extension::TestTimeFactor;

use core::any::Any;
use core::fmt;
use fraktor_actor::adaptor;

#[cfg(test)]
#[path = "fraktor_spec_test.rs"]
mod tests;

/// Owns the actor system of a test and stops it when the test is done.
///
/// Mirrors `org.apache.pekko.testkit.PekkoSpec` for the parts that the ported
/// tests need. Pekko extends `TestKit`, which owns the system and the test
/// actor, and mixes in `BeforeAndAfterAll`, whose `beforeAll` runs `atStartup`
/// and whose `afterAll` runs `beforeTermination`, `shutdown`, and
/// `afterTermination`. The port composes a `TestKit` instead of extending it,
/// takes the hooks as an object, and makes `terminate` play the role of
/// `afterAll`. The parts of the original that belong to later goals are not
/// ported: the coroner, `muteDeadLetters`, `spawn`, `log`, the configuration
/// constructors, `patience`, and the equality constraints.
///
/// The system is created with a panic catcher, so a failing actor of the test
/// becomes a supervisor decision instead of unwinding through the test. Pekko
/// gets the same behaviour from its dispatcher.
pub struct FraktorSpec {
  test_kit: TestKit,
  hooks: Box<dyn FraktorSpecHooks>,
  terminated: bool,
}

impl FraktorSpec {
  /// Creates the actor system with the given name, its test kit, and the test
  /// actor, then runs `at_startup`.
  pub fn with_hooks(system_name: &str, hooks: Box<dyn FraktorSpecHooks>) -> Self {
    Self::with_hooks_and_settings(system_name, hooks, None)
  }

  /// Creates the spec with `factor` as the test time factor and no hooks.
  ///
  /// Mirrors `PekkoSpec(Map("pekko.test.timefactor" -> factor))`: every dilated
  /// duration the spec and the probes built from it use is scaled by `factor`.
  pub fn with_time_factor(system_name: &str, factor: TestTimeFactor) -> Self {
    Self::with_hooks_and_settings(system_name, Box::new(NoHooks), Some(factor))
  }

  /// Creates the spec with `configs` as the system's dispatcher
  /// definitions, in addition to the calling-thread dispatcher every
  /// spec's system knows.
  ///
  /// Mirrors a `PekkoSpec` built from a configuration text that defines
  /// a dispatcher, as the original's `"disp1.type=Dispatcher"` does:
  /// a definition in `configs` whose id is the calling-thread
  /// dispatcher's own id is the one the system uses, because the
  /// caller's definitions are placed before the testkit's.
  pub fn with_dispatchers(system_name: &str, configs: Vec<DispatcherConfig>) -> Self {
    Self::with_hooks_and_setup(system_name, Box::new(NoHooks), None, configs, ActorSystemSetup::empty())
  }

  /// Creates the spec whose system starts from `setup`, with no hooks.
  ///
  /// Mirrors `PekkoSpec(config)` and `ActorSystem(name, config)` for the
  /// settings the port takes as typed setup values, such as
  /// `DebugSettings` for `pekko.actor.debug.*`. The testkit merges its
  /// calling-thread dispatcher definition into any caller-supplied
  /// `Dispatchers` table when absent; use
  /// [`with_dispatchers`](Self::with_dispatchers) to pass extra
  /// `DispatcherConfig` definitions.
  pub fn with_setup(system_name: &str, setup: ActorSystemSetup) -> Self {
    Self::with_hooks_and_setup(system_name, Box::new(NoHooks), None, Vec::new(), setup)
  }

  fn with_hooks_and_settings(
    system_name: &str,
    hooks: Box<dyn FraktorSpecHooks>,
    factor: Option<TestTimeFactor>,
  ) -> Self {
    Self::with_hooks_and_setup(system_name, hooks, factor, Vec::new(), ActorSystemSetup::empty())
  }

  fn with_hooks_and_setup(
    system_name: &str,
    hooks: Box<dyn FraktorSpecHooks>,
    factor: Option<TestTimeFactor>,
    configs: Vec<DispatcherConfig>,
    setup: ActorSystemSetup,
  ) -> Self {
    // Every spec's system knows the calling-thread dispatcher, as
    // Pekko's testkit `reference.conf` defines
    // `pekko.test.calling-thread-dispatcher` for every system built
    // with the testkit on the classpath. Caller definitions take
    // precedence over the testkit's for the same id.
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let dispatchers = if let Some(existing) = setup.get::<Dispatchers>() {
      let mut merged = existing.clone();
      for config in configs {
        merged = merged.with_config_if_absent(config);
      }
      merged.with_config_if_absent(calling_thread)
    } else {
      let mut definitions = configs;
      definitions.push(calling_thread);
      Dispatchers::new(definitions)
    };
    let setup = setup.and(dispatchers);
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      system_name,
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    system.set_dead_letter_trampoline(Arc::new(SenderThreadTrampoline::new()));
    Self::install_event_listener(&mut system);
    adaptor::attach_wait_driver(&system);
    let settings = match factor {
      | Some(factor) => TestKitSettings::with_time_factor(factor),
      | None => TestKitSettings::from_system(&system),
    };
    let mut spec = Self { test_kit: TestKit::with_settings(system, settings), hooks, terminated: false };
    spec.hooks.at_startup(&mut spec.test_kit);
    spec
  }

  fn install_event_listener(system: &mut ActorSystem) {
    let registry = Arc::new(EventSinkRegistry::with_event_stream_subscription(system.uid()));
    install_listener(system, &registry);
    system.set_event_sink(registry);
    system.run_until_idle();
  }

  /// Creates the spec with the given name and no startup or shutdown hooks.
  pub fn new(system_name: &str) -> Self {
    Self::with_hooks(system_name, Box::new(NoHooks))
  }

  /// Returns the actor system owned by this spec.
  pub fn system(&self) -> &ActorSystem {
    self.test_kit.system()
  }

  /// Returns the actor system owned by this spec, mutably.
  pub fn system_mut(&mut self) -> &mut ActorSystem {
    self.test_kit.system_mut()
  }

  /// Returns the test kit of this spec, corresponding to the `TestKitBase` that
  /// the spec inherits.
  pub fn test_kit_mut(&mut self) -> &mut TestKit {
    &mut self.test_kit
  }

  /// Returns the test kit settings of the actor system.
  pub fn test_kit_settings(&self) -> TestKitSettings {
    self.test_kit.test_kit_settings()
  }

  /// Returns the handle of the test actor, corresponding to Pekko's `testActor`.
  pub fn test_actor(&self) -> ActorRef {
    self.test_kit.test_actor()
  }

  /// Waits for the next message of the test actor and checks it, corresponding
  /// to Pekko's `expectMsg`.
  pub fn expect_msg<E>(&mut self, expected: &E) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    self.test_kit.expect_msg(expected)
  }

  /// Waits at most `max` for the next message and checks it.
  pub fn expect_msg_within<E>(&mut self, max: Duration, expected: &E) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    self.test_kit.expect_msg_within(max, expected)
  }

  /// Waits for the next message and returns it when it carries a `T`.
  pub fn expect_msg_type<T: Any + Clone>(&mut self) -> T {
    self.test_kit.expect_msg_type()
  }

  /// Waits for the next message and returns it when it is of one of `classes`.
  pub fn expect_msg_any_class_of<T: Any + Clone>(&mut self, classes: &[ClassOf<T>]) -> T {
    self.test_kit.expect_msg_any_class_of(classes)
  }

  /// Waits for one message per entry in `classes` and returns them.
  pub fn expect_msg_all_class_of<T: Any + Clone>(&mut self, classes: &[ClassOf<T>]) -> Vec<T> {
    self.test_kit.expect_msg_all_class_of(classes)
  }

  /// Waits at most `max` for one message per entry in `classes`.
  pub fn expect_msg_all_class_of_within<T: Any + Clone>(&mut self, max: Duration, classes: &[ClassOf<T>]) -> Vec<T> {
    self.test_kit.expect_msg_all_class_of_within(max, classes)
  }

  /// Waits for one message per entry in `classes` and returns them.
  pub fn expect_msg_all_conforming_of<T: Any + Clone>(&mut self, classes: &[ClassOf<T>]) -> Vec<T> {
    self.test_kit.expect_msg_all_conforming_of(classes)
  }

  /// Waits at most `max` for one message per entry in `classes`.
  pub fn expect_msg_all_conforming_of_within<T: Any + Clone>(
    &mut self,
    max: Duration,
    classes: &[ClassOf<T>],
  ) -> Vec<T> {
    self.test_kit.expect_msg_all_conforming_of_within(max, classes)
  }

  /// Installs the pilot that runs for each message of the test actor before it
  /// is queued, corresponding to `setAutoPilot`.
  pub fn set_auto_pilot<P: AutoPilot + 'static>(&self, pilot: P) {
    self.test_kit.set_auto_pilot(pilot);
  }

  /// Takes messages of the test actor while `pick` accepts them, corresponding
  /// to `receiveWhile`.
  pub fn receive_while<T>(&mut self, limits: ReceiveWhile, pick: impl FnMut(&Message) -> Option<T>) -> Vec<T> {
    self.test_kit.receive_while(limits, pick)
  }

  /// Waits until `condition` holds or the dilated `max` has passed,
  /// corresponding to `awaitCond`.
  ///
  /// The system keeps running between evaluations, also after `terminate`,
  /// where a condition such as "every actor is terminated" reads the system
  /// through a [`WeakActorSystem`](fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem)
  /// taken before the call.
  pub fn await_cond(&mut self, condition: impl FnMut() -> bool, max: Duration) {
    self.test_kit.await_cond(condition, max);
  }

  /// Runs `assertion` until it stops failing, corresponding to `awaitAssert`.
  pub fn await_assert<T>(&mut self, max: Duration, interval: Duration, assertion: impl FnMut() -> T) -> T {
    self.test_kit.await_assert(max, interval, assertion)
  }

  /// Runs `assertion` again and again until it stops failing or `max` passes,
  /// corresponding to ScalaTest's `Eventually`.
  pub fn eventually(&mut self, max: Duration, interval: Duration, assertion: impl FnMut()) {
    self.test_kit.eventually(max, interval, assertion)
  }

  /// Runs `body` with its waits clamped to the `max` that is left.
  ///
  /// Mirrors `TestKitBase.within`: `expectMsg`, `expectNoMessage`, and the
  /// waits those share use the remaining time of the scope when that is shorter
  /// than the wait they ask for, so a final `expectNoMessage` checks up to the
  /// end of the scope and no further. `awaitAssert` and `eventually` take the
  /// `max` they are given and do not use the scope's remaining time. A nested
  /// `within` keeps the earlier deadline, and the deadline is restored even
  /// when `body` fails. Once `body` returns, the call fails when it took longer
  /// than the scope, unless the last wait was a no-message check that used up
  /// the scope on purpose; the no-message flag is cleared at the entry of this
  /// call and by `receiveOne`, which are the only two places that set it back
  /// to `false`.
  pub fn within<T>(&mut self, max: Duration, body: impl FnOnce(&mut Self) -> T) -> T {
    self.within_range(Duration::ZERO, max, body)
  }

  /// Runs `body` with its waits clamped to the `max` that is left, and checks
  /// that it ran for at least `min` and at most the scope.
  ///
  /// Mirrors `TestKitBase.within(min, max)`: `max` is dilated but `min` is not.
  /// When the surrounding scope has less than `min` left, the call fails before
  /// running `body`; otherwise the waits clamp to the scope's deadline. Once
  /// `body` returns, the call fails when it ran for less than `min`, and -- when
  /// the last wait was not a no-message check -- for longer than the scope. The
  /// deadline is restored even when `body` fails.
  ///
  /// # Panics
  ///
  /// Panics when the surrounding scope cannot satisfy `min`, when `body` ran for
  /// less than `min`, or when it exceeded the scope.
  pub fn within_range<T>(&mut self, min: Duration, max: Duration, body: impl FnOnce(&mut Self) -> T) -> T {
    let body = UserValue::new(body);
    let scope = self.test_kit.scope();
    let previous = *scope.borrow();
    let started = Instant::now();
    let dilated_max = self.test_kit.test_kit_settings().dilated(max);
    if let Some(previous) = previous {
      let remaining = previous.saturating_duration_since(started);
      assert!(remaining >= min, "required min time {min:?} not possible, only {remaining:?} left");
    }
    let requested = started + dilated_max;
    let deadline = previous.map_or(requested, |previous| requested.min(previous));
    let max_diff = deadline.saturating_duration_since(started);
    *scope.borrow_mut() = Some(deadline);
    self.test_kit.reset_last_was_no_msg();
    let _reset = ScopeReset { scope, previous };
    // The value belongs to this call until it returns.
    let mut value = DropOneByOne(Some(body.into_inner()(self)));
    let elapsed = started.elapsed();
    assert!(min <= elapsed, "block took {elapsed:?}, should at least have been {min:?}");
    if !self.test_kit.last_was_no_msg() {
      assert!(elapsed <= max_diff, "block took {elapsed:?}, exceeding {max_diff:?}");
    }
    value.take().expect("nobody else takes the value")
  }

  /// Runs `body` while counting the log events `filter` matches, then
  /// checks the count against the filter's occurrences.
  ///
  /// The spec counts each log delivery to its event stream listener once.
  /// The sink uses the filters to mute its output. Other stream subscribers
  /// still receive the events. The most recently armed matching filter
  /// counts each event, as in Pekko's
  /// `TestEventListener.filter`. A filter built without
  /// [`with_occurrences`](EventFilter::with_occurrences) carries
  /// `usize::MAX`, which checks no count.
  ///
  /// The `FraktorSpec` form of [`EventFilter::intercept`]: the body
  /// receives this spec, so it can call `within`, `expect_msg`, and
  /// `actor_of` while the filter is armed, which the
  /// `&mut ActorSystem` form cannot offer without a borrow conflict.
  ///
  /// # Panics
  ///
  /// Panics when the spec's system has no event sink, or when the
  /// number of matching events after the body differs from a finite
  /// filter's occurrences.
  pub fn intercept<R>(&mut self, filter: &EventFilter, body: impl FnOnce(&mut Self) -> R) -> R {
    self.filter_events(slice::from_ref(filter), body)
  }

  /// Runs `body` while the spec counts the events matched by
  /// `filters`, then checks that each filter matched its occurrences.
  /// As with [`intercept`](Self::intercept), a matching event still
  /// reaches the event stream's subscribers.
  ///
  /// Mirrors Pekko's `filterEvents(filters)(block)`: every filter is
  /// armed in slice order and evaluated in reverse (LIFO) order, with
  /// only the first matching filter counting each event (later filters
  /// in `filters` take precedence over earlier ones). The body runs on
  /// this spec, the system is driven to idle, and each filter's count
  /// is compared with its own occurrences before all of them are
  /// disarmed. A filter built without
  /// [`with_occurrences`](EventFilter::with_occurrences) carries
  /// `usize::MAX`, which checks no count.
  ///
  /// # Panics
  ///
  /// Panics when the spec's system has no event sink, or when any
  /// finite filter's count after the body differs from its occurrences.
  pub fn filter_events<R>(&mut self, filters: &[EventFilter], body: impl FnOnce(&mut Self) -> R) -> R {
    let body = UserValue::new(body);
    let registry = self.event_registry();
    let base_leeway = self.test_kit_settings().test_event_filter_leeway();
    let leeway = self.test_kit_settings().dilated(base_leeway);
    let system_uid = self.system().uid();
    let _listener = EventFilterListenerScope::enter(self.system_mut(), &registry);
    registry.with_armed_filters(filters, system_uid, leeway, |ids| {
      // The outcome belongs to this call until it returns.
      let mut outcome = DropOneByOne(Some(body.into_inner()(self)));
      self.system_mut().run_until_idle();
      if !registry.all_satisfied(filters, ids) {
        let now = Instant::now();
        let deadline = now.checked_add(leeway).or_else(|| now.checked_add(base_leeway)).unwrap_or(now);
        while Instant::now() < deadline {
          if !self.system_mut().run_one() {
            let left = deadline.saturating_duration_since(Instant::now());
            self.system_mut().await_envelope(left.min(Duration::from_millis(10)));
          }
          if registry.all_satisfied(filters, ids) {
            break;
          }
        }
        self.system_mut().run_until_idle();
      }
      outcome.take().expect("nobody else takes the outcome")
    })
  }

  /// Declares that exception type `child` is a subtype of `parent` for
  /// `EventFilter` cause matching on this spec's event sink registry.
  pub fn declare_cause_subclass(&self, child: impl Into<String>, parent: impl Into<String>) {
    // The spec may have no registry, and neither name may panic while that failure unwinds.
    let (child, parent) = (UserValue::new(child), UserValue::new(parent));
    let registry = self.event_registry();
    registry.declare_cause_subclass(child.into_inner(), parent.into_inner());
  }

  /// Returns the event sink registry this spec's system publishes to.
  fn event_registry(&self) -> Arc<EventSinkRegistry> {
    let sink = self.system().event_sink().expect("the spec system has an event sink");
    Arc::new(sink.as_any().downcast_ref::<EventSinkRegistry>().expect("the spec uses an EventSinkRegistry").clone())
  }

  /// Returns the time left in the innermost `within` scope.
  ///
  /// Mirrors `TestKitBase.remaining`: the time left saturates to zero once the
  /// deadline has passed.
  ///
  /// # Panics
  ///
  /// Panics when called outside of a `within` block.
  pub fn remaining(&self) -> Duration {
    self.test_kit.remaining()
  }

  /// Stops the actor system, corresponding to Pekko's `afterAll`.
  ///
  /// Runs `before_termination`, then the shutdown of the test kit, then
  /// `after_termination`, in that order. A second call is a no-op, as `afterAll`
  /// runs once.
  pub fn terminate(&mut self) {
    if self.terminated {
      return;
    }
    self.hooks.before_termination(&mut self.test_kit);
    self.test_kit.shutdown();
    self.hooks.after_termination(&mut self.test_kit);
    self.terminated = true;
  }
}

struct NoHooks;

impl FraktorSpecHooks for NoHooks {}

/// Restores the surrounding `within` deadline when a scope ends.
struct ScopeReset {
  scope: Rc<RefCell<Option<Instant>>>,
  previous: Option<Instant>,
}

impl Drop for ScopeReset {
  fn drop(&mut self) {
    *self.scope.borrow_mut() = self.previous;
  }
}
