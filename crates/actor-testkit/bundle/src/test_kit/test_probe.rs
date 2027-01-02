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

//! A probe that sends, receives, and replies on behalf of a test.

use core::any::Any;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;

use crate::test_kit::expected_messages::ClassOf;
use crate::test_kit::test_kit_base::CONDITION_INTERVAL;
use crate::test_kit::AutoPilot;
use crate::test_kit::ReceiveWhile;
use crate::test_kit::ReceivedMessage;
use crate::test_kit::TestKitBase;
use crate::test_kit_extension::TestKitSettings;

#[cfg(test)]
#[path = "test_probe_test.rs"]
mod tests;

/// The name a probe uses when it is given none.
use core::fmt;
const DEFAULT_PROBE_NAME: &str = "testProbe";

/// A test actor that a test uses directly, without owning the system.
///
/// Mirrors `org.apache.pekko.testkit.TestProbe`, which is a `TestKit` whose
/// test actor carries the probe's name. The probe reaches the system through a
/// weak handle, because the test owns the system and the probe must not keep
/// it alive; it creates children under its own test actor, watches actors, and
/// waits for messages with the same procedure as a test kit.
pub struct TestProbe {
  base: TestKitBase,
}

impl TestProbe {
  /// Creates a probe in `system` with the default name.
  pub fn new(system: &mut ActorSystem) -> Self {
    Self::with_name(system, DEFAULT_PROBE_NAME)
  }

  /// Creates a probe in `system` whose test actor is named `name`.
  ///
  /// The name is a prefix: a counter is appended, as Pekko does, so two probes
  /// can share a name.
  pub fn with_name(system: &mut ActorSystem, name: &str) -> Self {
    let settings = TestKitSettings::from_system(system);
    Self::with_settings_and_name(system, settings, name)
  }

  /// Creates a probe in `system` using `settings` for its waits.
  ///
  /// A test that built its `FraktorSpec` with a time factor passes the spec's
  /// settings here so the probe's waits use the same factor.
  pub fn with_settings(system: &mut ActorSystem, settings: TestKitSettings) -> Self {
    Self::with_settings_and_name(system, settings, DEFAULT_PROBE_NAME)
  }

  fn with_settings_and_name(system: &mut ActorSystem, settings: TestKitSettings, name: &str) -> Self {
    let base = TestKitBase::new(system, settings, Some(name));
    Self { base }
  }

  /// Returns the handle of the probe's test actor, corresponding to `ref`.
  pub fn ref_handle(&self) -> ActorRef {
    self.base.test_actor()
  }

  /// Sends `message` to `target` using the probe as the sender.
  pub fn send(&self, target: &ActorRef, message: impl Any + Send + Sync) {
    target.tell(message, self.base.test_actor());
  }

  /// Sends the last message the probe took from its queue to `target`, from
  /// the sender it came from.
  ///
  /// Mirrors `TestProbe.forward(actor)`.
  ///
  /// # Panics
  ///
  /// Panics when no message has been taken yet.
  pub fn forward(&self, target: &ActorRef) {
    let last = self.last_message();
    target.tell(last.message().clone(), last.sender().clone());
  }

  /// Returns whether a message waits in the queue of the probe, corresponding
  /// to `msgAvailable`.
  pub fn msg_available(&self) -> bool {
    self.base.msg_available()
  }

  /// Returns the last message the probe took from its queue.
  ///
  /// # Panics
  ///
  /// Panics when no message has been taken yet, as Pekko's `lastMessage`
  /// yields `NullMessage` and any use of it fails.
  pub fn last_message(&self) -> &ReceivedMessage {
    match self.base.last_message() {
      | Some(message) => message,
      | None => panic!("no message has been received yet"),
    }
  }

  /// Installs the pilot that runs for each message before it is queued.
  pub fn set_auto_pilot<P: AutoPilot + 'static>(&self, pilot: P) {
    self.base.set_auto_pilot(Box::new(pilot));
  }

  /// Drops each message that `filter` accepts before it is queued.
  pub fn ignore_msg(&self, filter: impl Fn(&Message) -> bool + Send + 'static) {
    self.base.ignore_msg(Box::new(filter));
  }

  /// Stops dropping messages, corresponding to `ignoreNoMsg`.
  pub fn ignore_no_msg(&self) {
    self.base.ignore_no_msg();
  }

  /// Starts a child of the probe's test actor with a generated name and the
  /// stopping strategy, corresponding to Pekko's `childActorOf(props)`.
  pub fn child_actor_of(&mut self, props: Props) -> ActorRef {
    self.base.child_actor_of(props, None, SupervisorStrategy::stopping_strategy())
  }

  /// Starts a child of the probe's test actor with `name` and the stopping
  /// strategy.
  pub fn child_actor_of_named(&mut self, props: Props, name: &str) -> ActorRef {
    self.base.child_actor_of(props, Some(name), SupervisorStrategy::stopping_strategy())
  }

  /// Starts a child of the probe's test actor with `strategy`.
  ///
  /// Mirrors `TestKitBase.childActorOf(props, supervisorStrategy)`.
  pub fn child_actor_of_with_supervisor(&mut self, props: Props, strategy: SupervisorStrategy) -> ActorRef {
    self.base.child_actor_of(props, None, strategy)
  }

  /// Has the probe's test actor watch `target`.
  ///
  /// Mirrors `TestKitBase.watch`: the request is a message to the test actor,
  /// so it waits behind the messages sent before it, and a stopped test actor
  /// leaves it to dead letters.
  pub fn watch(&mut self, target: &ActorRef) {
    self.base.watch(target);
  }

  /// Has the probe's test actor stop watching `target`.
  ///
  /// Mirrors `TestKitBase.unwatch`: the request is a message to the test actor,
  /// as that of [`watch`](Self::watch) is.
  pub fn unwatch(&mut self, target: &ActorRef) {
    self.base.unwatch(target);
  }

  /// Waits for the next message and checks it.
  pub fn expect_msg<E>(&mut self, expected: &E) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.default_timeout();
    self.base.expect_msg_with(max, expected, None)
  }

  /// Waits at most `max` for the next message and checks it.
  pub fn expect_msg_within<E>(&mut self, max: Duration, expected: &E) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_with(max, expected, None)
  }

  /// Waits at most `max` for the next message, checks it, and names `hint`
  /// when it fails.
  pub fn expect_msg_hint<E>(&mut self, max: Duration, hint: &str, expected: &E) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_with(max, expected, Some(hint))
  }

  /// Waits for the next message and returns it when it carries a `T`.
  pub fn expect_msg_type<T: Any + Clone>(&mut self) -> T {
    let max = self.default_timeout();
    self.base.expect_msg_type(max)
  }

  /// Waits at most `max` for the next message and returns it when it carries a
  /// `T`.
  pub fn expect_msg_type_within<T: Any + Clone>(&mut self, max: Duration) -> T {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_type(max)
  }

  /// Waits at most `max` for the next message and returns what `pick` makes of
  /// it, naming `hint` when it fails.
  ///
  /// Mirrors `expectMsgPF(max, hint)(f)`: a `None` of `pick` stands for a
  /// message that the partial function is not defined at.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives within the dilated `max`, or when `pick`
  /// returns `None`.
  pub fn expect_msg_pf<T>(&mut self, max: Duration, hint: &str, pick: impl FnOnce(&Message) -> Option<T>) -> T {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_pf(max, hint, pick)
  }

  /// Waits for the next message and returns it when it equals one of
  /// `expected`.
  pub fn expect_msg_any_of<E>(&mut self, expected: &[&E]) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.default_timeout();
    self.base.expect_msg_any_of(max, expected)
  }

  /// Waits at most `max` for the next message and returns it when it equals
  /// one of `expected`.
  pub fn expect_msg_any_of_within<E>(&mut self, max: Duration, expected: &[&E]) -> Message
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_any_of(max, expected)
  }

  /// Waits for one message per entry in `expected`, in any order, and returns
  /// them in the order in which they arrived.
  pub fn expect_msg_all_of<E>(&mut self, expected: &[&E]) -> Vec<Message>
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.default_timeout();
    self.base.expect_msg_all_of(max, expected).into_inner()
  }

  /// Waits at most `max` for one message per entry in `expected`, in any order.
  pub fn expect_msg_all_of_within<E>(&mut self, max: Duration, expected: &[&E]) -> Vec<Message>
  where
    E: ?Sized + fmt::Debug,
    Message: PartialEq<E>,
  {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_all_of(max, expected).into_inner()
  }

  /// Waits for the next message and returns it when it is of one of `classes`.
  pub fn expect_msg_any_class_of<T: Any + Clone>(&mut self, classes: &[ClassOf<T>]) -> T {
    let max = self.default_timeout();
    self.base.expect_msg_any_class_of(max, classes)
  }

  /// Waits at most `max` for the next message and returns it when it is of one
  /// of `classes`.
  pub fn expect_msg_any_class_of_within<T: Any + Clone>(&mut self, max: Duration, classes: &[ClassOf<T>]) -> T {
    let max = self.base.settings().dilated(max);
    self.base.expect_msg_any_class_of(max, classes)
  }

  /// Waits at most `max` for the next message and returns it when it is the
  /// `Terminated` of `target`, which the probe must [`watch`](Self::watch).
  ///
  /// Mirrors `expectTerminated(target, max)`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives within the dilated `max`, or when the next
  /// message is not the [`Terminated`] of `target`.
  pub fn expect_terminated(&mut self, target: &ActorRef, max: Duration) -> Terminated {
    let max = self.base.settings().dilated(max);
    self.base.expect_terminated(target, max)
  }

  /// Waits at most `max` for the next message and returns it when it is a
  /// `Terminated` message.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives within the dilated `max`, or when the next
  /// message is not a [`Terminated`].
  pub fn expect_msg_terminated_within(&mut self, max: Duration) -> Terminated {
    let max = self.base.settings().dilated(max);
    let received = self.base.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsg waiting for Terminated");
    };
    let found = received.message();
    match found.downcast_ref::<Terminated>() {
      | Some(terminated) => terminated.clone(),
      | None => panic!("expected Terminated, found {found:?}"),
    }
  }

  /// Waits until `max` for no message at all.
  ///
  /// `max` is used as given; Pekko's `expectNoMessage(max)` does not dilate its
  /// argument either.
  pub fn expect_no_message(&mut self, max: Duration) {
    self.base.expect_no_message(max);
  }

  /// Waits for no message at all until the dilated default of the settings has
  /// passed, corresponding to `expectNoMessage()`.
  pub fn expect_no_message_default(&mut self) {
    let settings = self.base.settings();
    self.base.expect_no_message(settings.dilated(settings.expect_no_message_default_timeout()));
  }

  /// Takes the next message, waiting at most `max` for it, or returns `None`.
  ///
  /// Mirrors `receiveOne`: `max` is not dilated, and a `max` of zero only takes
  /// a message that has already arrived.
  pub fn receive_one(&mut self, max: Duration) -> Option<ReceivedMessage> {
    self.base.receive_one(max).into_inner()
  }

  /// Waits until `condition` holds or the dilated `max` has passed.
  ///
  /// Mirrors `TestKitBase.awaitCond`: the timeout is scaled by the time factor,
  /// the condition is evaluated before the first wait, and the actor system
  /// keeps running between evaluations. A condition that never holds fails with
  /// a `timeout` assertion.
  pub fn await_cond(&mut self, condition: impl FnMut() -> bool, max: Duration) {
    self.await_cond_every(condition, max, CONDITION_INTERVAL, "");
  }

  /// Does what [`await_cond`](Self::await_cond) does, evaluating the condition
  /// every `interval` and naming `message` when it fails.
  ///
  /// Mirrors `awaitCond(p, max, interval, message)`: only `max` is dilated.
  pub fn await_cond_every(
    &mut self,
    condition: impl FnMut() -> bool,
    max: Duration,
    interval: Duration,
    message: &str,
  ) {
    let max = self.base.settings().dilated(max);
    self.base.await_cond(condition, max, interval, message);
  }

  /// Receives `n` messages before a single shared deadline.
  ///
  /// Mirrors `TestKitBase.receiveN`: `max` is dilated and the whole call costs
  /// at most that much, rather than `n * max`.
  pub fn receive_n(&mut self, n: usize, max: Duration) -> Vec<ReceivedMessage> {
    if n == 0 {
      return Vec::new();
    }
    let max = self.base.settings().dilated(max);
    self.base.receive_n(n, max).into_inner()
  }

  /// Takes messages while `pick` accepts them and returns what it picked,
  /// corresponding to `receiveWhile`.
  ///
  /// The call ends at the first message `pick` rejects, which stays queued for
  /// the next wait, or at the first of the [`ReceiveWhile`] limits.
  pub fn receive_while<T>(&mut self, limits: ReceiveWhile, pick: impl FnMut(&Message) -> Option<T>) -> Vec<T> {
    self.base.receive_while(limits, pick).into_inner()
  }

  /// Waits until `predicate` accepts a message, dropping the ones before it.
  ///
  /// # Panics
  ///
  /// Panics when no message is accepted before `max` passes.
  pub fn fish_for_message(&mut self, max: Duration, predicate: impl Fn(&Message) -> bool) -> Message {
    let max = self.base.settings().dilated(max);
    self.base.fish_for_message(max, "", move |message| Some(predicate(message)))
  }

  /// Waits until `pick` answers `Some(true)` for a message, dropping the ones
  /// before it, and names `hint` when it fails.
  ///
  /// Mirrors `fishForMessage(max, hint)(f)`: a `None` of `pick` stands for a
  /// message that the partial function is not defined at.
  ///
  /// # Panics
  ///
  /// Panics when no message is accepted before `max` passes, or when `pick`
  /// returns `None`.
  pub fn fish_for_message_hint(
    &mut self,
    max: Duration,
    hint: &str,
    pick: impl Fn(&Message) -> Option<bool>,
  ) -> Message {
    let max = self.base.settings().dilated(max);
    self.base.fish_for_message(max, hint, pick)
  }

  /// Waits until `pick` accepts a message, returning what it picks.
  ///
  /// # Panics
  ///
  /// Panics when no message is picked before `max` passes.
  pub fn fish_for_specific_message<T>(&mut self, max: Duration, pick: impl Fn(&Message) -> Option<T>) -> T {
    let max = self.base.settings().dilated(max);
    self.base.fish_for_specific_message(max, "", pick)
  }

  /// Does what [`fish_for_specific_message`](Self::fish_for_specific_message)
  /// does, and names `hint` when it fails.
  ///
  /// # Panics
  ///
  /// Panics when no message is picked before `max` passes.
  pub fn fish_for_specific_message_hint<T>(
    &mut self,
    max: Duration,
    hint: &str,
    pick: impl Fn(&Message) -> Option<T>,
  ) -> T {
    let max = self.base.settings().dilated(max);
    self.base.fish_for_specific_message(max, hint, pick)
  }

  fn default_timeout(&self) -> Duration {
    let settings = self.base.settings();
    settings.dilated(settings.single_expect_default_timeout())
  }
}
