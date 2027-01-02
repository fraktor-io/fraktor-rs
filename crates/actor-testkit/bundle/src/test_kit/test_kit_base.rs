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

//! The waiting and matching that a test kit and a test probe share.

use core::any::Any;
use core::fmt::Debug;
use core::time::Duration;

use std::cell::RefCell;
use std::panic::AssertUnwindSafe;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use fraktor_actor_domain::collections::MessageMismatch;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::UserValue;

use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use crate::test_kit::expected_messages::ClassOf;
use crate::test_kit::set_auto_pilot::SetAutoPilot;
use crate::test_kit::set_ignore::SetIgnore;
use crate::test_kit::un_watch::UnWatch;
use crate::test_kit::watch::Watch;
use crate::test_kit::AutoPilot;
use crate::test_kit::ReceiveWhile;
use crate::test_kit::ReceivedMessage;
use crate::test_kit::TestActor;
use crate::test_kit::TestActorQueue;
use crate::test_kit_extension::TestKitSettings;

#[cfg(test)]
#[path = "test_kit_base_test.rs"]
mod tests;

/// The name a test actor gets when its owner does not choose one.
use std::panic;
const DEFAULT_TEST_ACTOR_NAME: &str = "testActor";

/// The interval that names one test actor apart from the next.
static TEST_ACTOR_ID: AtomicUsize = AtomicUsize::new(0);

/// The interval at which a waiting test checks for a message while it waits on
/// a boundary that does not signal arrivals by itself.
const POLL_INTERVAL: Duration = Duration::from_millis(10);
/// The default interval at which Pekko's `awaitCond` evaluates a condition.
pub(crate) const CONDITION_INTERVAL: Duration = Duration::from_millis(100);
/// The most messages a wait whose time is up delivers while it looks for a
/// message to the test actor.
const SETTLE_LIMIT: usize = 1024;
/// How long `TestKitBase` waits for its test actor to start, before dilation,
/// as Pekko's `testActor` does.
const TEST_ACTOR_START_TIMEOUT: Duration = Duration::from_secs(3);

/// The part of a test kit that receives messages and checks them.
///
/// Mirrors `org.apache.pekko.testkit.TestKitBase`. Pekko keeps a blocking
/// queue and a test actor that runs on the calling-thread dispatcher; the port
/// keeps the same queue and the same observation order, and drives the actor
/// system on the test thread instead of blocking on a dispatcher.
///
/// Every waiting method goes through [`TestKitBase::receive_one`], so the
/// deadline is checked between messages rather than after a burst. An actor
/// that keeps sending therefore cannot push a wait past its deadline.
pub(crate) struct TestKitBase {
  system: WeakActorSystem,
  test_actor: ActorRef,
  queue: Arc<TestActorQueue>,
  /// The kit may be its last owner, beside the queue. So it drops the message
  /// by itself, as that may panic.
  last_message: DropOneByOne<Option<ReceivedMessage>>,
  settings: TestKitSettings,
  scope: Rc<RefCell<Option<Instant>>>,
  last_was_no_msg: bool,
}

impl TestKitBase {
  /// Returns the next unique test actor identifier shared across classic and
  /// typed testkits.
  pub(crate) fn next_test_actor_id() -> usize {
    TEST_ACTOR_ID.fetch_add(1, Ordering::Relaxed)
  }

  /// Creates the test actor named `name`, or the default name, in `system`.
  ///
  /// Mirrors `TestKitBase.testActor`: the actor starts below `/system` with a
  /// name numbered apart from every other test actor, and the call waits until
  /// it has started, as Pekko's `awaitCond(isStarted)` does for three dilated
  /// seconds.
  ///
  /// # Panics
  ///
  /// Panics when the system refuses the actor or it does not start in time.
  pub(crate) fn new(system: &ActorSystem, settings: TestKitSettings, name: Option<&str>) -> Self {
    let calling_thread = system.lookup_dispatcher(CALLING_THREAD_DISPATCHER_ID).is_ok();
    let system = system.downgrade();
    let queue = Arc::new(TestActorQueue::new());
    let label = format!("{}-{}", name.unwrap_or(DEFAULT_TEST_ACTOR_NAME), Self::next_test_actor_id());
    let test_actor = spawn_test_actor(&system, &label, Arc::clone(&queue), calling_thread);
    let base = Self {
      system,
      test_actor,
      queue,
      last_message: DropOneByOne(None),
      settings,
      scope: Rc::new(RefCell::new(None)),
      last_was_no_msg: false,
    };
    base.await_start(settings.dilated(TEST_ACTOR_START_TIMEOUT));
    base
  }

  /// Drives the system until the test actor has started, checking every
  /// [`POLL_INTERVAL`] as Pekko's `awaitCond(isStarted, .., 10.millis)` does.
  ///
  /// # Panics
  ///
  /// Panics when the test actor has not started within `max`.
  fn await_start(&self, max: Duration) {
    let now = Instant::now();
    let deadline = now.checked_add(max).or_else(|| now.checked_add(TEST_ACTOR_START_TIMEOUT)).unwrap_or(now);
    while !self.queue.has_started() {
      let left = deadline.saturating_duration_since(Instant::now());
      assert!(left > Duration::ZERO, "timeout {max:?} expired while the test actor started");
      if self.system.run_one() {
        continue;
      }
      self.await_one(left.min(POLL_INTERVAL));
    }
  }

  /// Returns the handle of the test actor.
  pub(crate) fn test_actor(&self) -> ActorRef {
    self.test_actor.clone()
  }

  /// Returns the settings of the test kit.
  pub(crate) fn settings(&self) -> TestKitSettings {
    self.settings
  }

  /// Returns the handle that holds the deadline of the enclosing `within`.
  pub(crate) fn scope(&self) -> Rc<RefCell<Option<Instant>>> {
    Rc::clone(&self.scope)
  }

  /// Clears the flag that tells a `within` scope its last wait was a
  /// no-message check.
  ///
  /// Mirrors the `lastWasNoMsg = false` that Pekko's `within` performs before
  /// it runs the body.
  pub(crate) fn reset_last_was_no_msg(&mut self) {
    self.last_was_no_msg = false;
  }

  /// Returns whether the last wait was a no-message check.
  ///
  /// Mirrors `TestKitBase.lastWasNoMsg`: a `within` scope skips its elapsed
  /// check after `expectNoMessage`, because that call waits out the scope on
  /// purpose.
  pub(crate) fn last_was_no_msg(&self) -> bool {
    self.last_was_no_msg
  }

  /// Shortens `max` so that the waits that go through it do not pass the
  /// deadline of a `within` scope.
  ///
  /// Mirrors `TestKitBase.remainingOrDefault`: a wait inside `within` uses the
  /// time the scope has left when that is shorter than the wait it asked for.
  /// Only `expect_no_message` and `receive_one_settling` call this, which
  /// is what `expectMsg` and the no-message check rely on; `receive_while`,
  /// `await_assert`, `eventually`, and `await_cond` take the `max` they are
  /// given and do not use the scope's remaining time. Nothing is clamped outside
  /// a scope.
  fn clamp(&self, max: Duration) -> Duration {
    match *self.scope.borrow() {
      | Some(deadline) => max.min(deadline.saturating_duration_since(Instant::now())),
      | None => max,
    }
  }

  /// Returns the last message taken from the queue.
  pub(crate) fn last_message(&self) -> Option<&ReceivedMessage> {
    self.last_message.as_ref()
  }

  /// Installs the filter that drops matching messages before they are queued.
  ///
  /// Mirrors `ignoreMsg`, which tells the test actor `SetIgnore`: messages
  /// already in its mailbox are still judged by the filter they were sent
  /// under.
  pub(crate) fn ignore_msg(&self, filter: Box<dyn Fn(&Message) -> bool + Send>) {
    let filter = UserValue::new(filter);
    let dead_letters = self.system.dead_letters();
    self.test_actor.tell(SetIgnore::new(filter.into_inner()), dead_letters);
  }

  /// Takes the filter of [`ignore_msg`](Self::ignore_msg) away.
  ///
  /// Mirrors `ignoreNoMsg`, which tells the test actor `SetIgnore(None)`.
  pub(crate) fn ignore_no_msg(&self) {
    self.test_actor.tell(SetIgnore::none(), self.system.dead_letters());
  }

  /// Returns whether a message waits in the queue, as `msgAvailable` does.
  pub(crate) fn msg_available(&self) -> bool {
    self.queue.has_messages()
  }

  /// Installs the pilot that runs for each message before it is queued.
  ///
  /// Mirrors `setAutoPilot`, which tells the test actor `SetAutoPilot`.
  pub(crate) fn set_auto_pilot(&self, pilot: Box<dyn AutoPilot>) {
    let pilot = UserValue::new(pilot);
    let dead_letters = self.system.dead_letters();
    self.test_actor.tell(SetAutoPilot::new(pilot.into_inner()), dead_letters);
  }

  /// Waits for the next message and returns it when it equals `expected`.
  ///
  /// Mirrors `TestKitBase.expectMsg_internal`: a timeout produces a failure
  /// that names the deadline, and a different value produces a failure that
  /// names both values. Both carry the hint when one is given.
  pub(crate) fn expect_msg_with<E>(&mut self, max: Duration, expected: &E, hint: Option<&str>) -> Message
  where
    E: ?Sized + Debug,
    Message: PartialEq<E>,
  {
    let hint = hint.map(|hint| format!(": {hint}")).unwrap_or_default();
    let received = self.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsg while waiting for {expected:?}{hint}");
    };
    let found = received.message();
    assert!(*found == *expected, "expected {expected:?}, found {found:?}{hint}");
    found.clone()
  }

  /// Waits for the next message and returns it when it carries a `T`.
  pub(crate) fn expect_msg_type<T: Any + Clone>(&mut self, max: Duration) -> T {
    let received = self.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsgType waiting for a value of the expected type");
    };
    let found = received.message();
    match found.downcast_ref::<T>() {
      | Some(value) => value.clone(),
      | None => panic!("expected a value of the expected type, found {found:?}"),
    }
  }

  /// Waits for the next message and returns what `pick` makes of it.
  ///
  /// Mirrors `TestKitBase.expectMsgPF`: a `None` of `pick` stands for a message
  /// that the partial function is not defined at, and fails the call.
  pub(crate) fn expect_msg_pf<T>(&mut self, max: Duration, hint: &str, pick: impl FnOnce(&Message) -> Option<T>) -> T {
    let pick = UserValue::new(pick);
    let received = self.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsg: {hint}");
    };
    let found = received.message();
    pick.into_inner()(found).unwrap_or_else(|| panic!("expected: {hint} but got unexpected message {found:?}"))
  }

  /// Waits for the next message and returns it when it is the `Terminated` of
  /// `target`.
  ///
  /// Mirrors `TestKitBase.expectTerminated`.
  pub(crate) fn expect_terminated(&mut self, target: &ActorRef, max: Duration) -> Terminated {
    self.expect_msg_pf(max, &format!("Terminated {target}"), |message| {
      message.downcast_ref::<Terminated>().filter(|terminated| terminated.target() == target).cloned()
    })
  }

  /// Waits for the next message and returns it when it equals one of
  /// `expected`.
  ///
  /// Mirrors `TestKitBase.expectMsgAnyOf_internal`.
  pub(crate) fn expect_msg_any_of<E>(&mut self, max: Duration, expected: &[&E]) -> Message
  where
    E: ?Sized + Debug,
    Message: PartialEq<E>,
  {
    let received = self.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsgAnyOf waiting for {expected:?}");
    };
    let found = received.message();
    assert!(
      MessageMismatch::any_of(found, expected, &|message, value| *message == **value),
      "found unexpected {found:?}"
    );
    found.clone()
  }

  /// Waits for one message per entry in `expected` and returns them in the
  /// order in which they arrived.
  ///
  /// Mirrors `TestKitBase.expectMsgAllOf_internal`: every entry must equal a
  /// received message, and every received message an entry, in any order.
  pub(crate) fn expect_msg_all_of<E>(&mut self, max: Duration, expected: &[&E]) -> DropOneByOne<Vec<Message>>
  where
    E: ?Sized + Debug,
    Message: PartialEq<E>,
  {
    // The messages belong to the kit until a public method returns them.
    let received: Vec<Message> =
      self.receive_n(expected.len(), max).iter().map(|received| received.message().clone()).collect();
    let received = DropOneByOne(received);
    if let Some(diff) = MessageMismatch::all_of(expected, &received, &|message, value| *message == **value) {
      let missing: Vec<_> = diff.missing.iter().map(|&i| expected[i]).collect();
      let unexpected: Vec<_> = diff.unexpected.iter().map(|&i| &received[i]).collect();
      let missing_part = if missing.is_empty() { String::new() } else { format!("not found {missing:?} ") };
      let unexpected_part =
        if unexpected.is_empty() { String::new() } else { format!("found unexpected {unexpected:?}") };
      panic!("{missing_part}{unexpected_part}");
    }
    received
  }

  /// Waits for the next message and returns it when it is of one of `classes`.
  pub(crate) fn expect_msg_any_class_of<T: Any + Clone>(&mut self, max: Duration, classes: &[ClassOf<T>]) -> T {
    let received = self.receive_one(max);
    let Some(received) = received.as_ref() else {
      panic!("timeout ({max:?}) during expectMsgAnyClassOf waiting for {classes:?}");
    };
    let found = received.message();
    match found.downcast_ref::<T>() {
      | Some(value) if classes.iter().any(|class| class.matches(found)) => value.clone(),
      | _ => panic!("found unexpected {found:?} while waiting for {classes:?}"),
    }
  }

  /// Receives `n` messages before a single shared deadline.
  ///
  /// Mirrors `TestKitBase.receiveN_internal`: it computes `stop` once and
  /// hands each `receiveOne` only the time that is left, so the whole call
  /// costs at most `max` rather than `n * max`.
  pub(crate) fn receive_n(&mut self, n: usize, max: Duration) -> DropOneByOne<Vec<ReceivedMessage>> {
    if n == 0 {
      return DropOneByOne::default();
    }
    let stop = Instant::now().checked_add(max);
    let mut budget = SETTLE_LIMIT;
    // The messages belong to the kit until the call returns.
    let mut received = DropOneByOne(Vec::with_capacity(n));
    for got in 0..n {
      let remaining = stop.map_or(max, |deadline| deadline.saturating_duration_since(Instant::now()));
      let Some(message) = self.receive_one_settling(remaining, &mut budget).into_inner() else {
        panic!("timeout ({max:?}) while expecting {n} messages (got {got})");
      };
      received.push(message);
    }
    received
  }

  /// Takes messages while `pick` accepts them and returns what it picked.
  ///
  /// Mirrors `TestKitBase.receiveWhile`. The call ends at the first of: `pick`
  /// returning `None` for a message, which goes back to the head of the queue
  /// for the next wait; no message within `idle`; `messages` picked messages;
  /// or the deadline. The deadline is the dilated `max`, or without one the
  /// time left in the enclosing `within`, or the dilated single-expect default
  /// outside one. Afterwards the last message is the last one picked, or none;
  /// with a `messages` limit of 0 the call takes nothing and, as Pekko's
  /// returns before its first `receiveOne`, keeps the last message it found.
  /// The call counts as a no-message wait for `within`, as in Pekko, so a
  /// scope does not fail because the call used its time up.
  ///
  /// As in Pekko, a `pick` that runs past the deadline does not stop the call
  /// from taking messages that are already queued: a wait with no time left
  /// still takes a queued message, as `pollFirst` does in Pekko's `receiveOne`.
  ///
  /// A `max` that is given counts alone, also when the enclosing `within` ends
  /// before it: `receiveWhile` and its `receiveOne` do not look at the scope
  /// then (`TestKit.scala:275-280,788-795,844-852`).
  pub(crate) fn receive_while<T>(
    &mut self,
    limits: ReceiveWhile,
    pick: impl FnMut(&Message) -> Option<T>,
  ) -> DropOneByOne<Vec<T>> {
    let mut pick = DropOneByOne(Some(pick));
    let pick = pick.as_mut().expect("nobody else takes the function");
    let max = match limits.max_limit() {
      | Some(max) => self.settings.dilated(max),
      | None => self.remaining_or_default(),
    };
    let stop = Instant::now() + max;
    // The values belong to the kit until the call returns, also while `pick`
    // looks at the next message.
    let mut picked = DropOneByOne(Vec::new());
    let mut last_picked = DropOneByOne(None);
    let mut waited = false;
    let mut budget = SETTLE_LIMIT;
    while picked.len() < limits.message_limit() {
      waited = true;
      let mut wait = stop.saturating_duration_since(Instant::now());
      if let Some(idle) = limits.idle_limit() {
        wait = wait.min(idle);
      }
      let mut received = self.receive_one_unclamped(wait, &mut budget);
      let Some(value) = received.as_ref().and_then(|received| pick(received.message())) else {
        // Either nothing came, or `pick` leaves the message to the next wait.
        if let Some(received) = received.take() {
          self.queue.put_back(received);
        }
        break;
      };
      picked.push(value);
      last_picked = received;
    }
    if waited {
      self.last_message = last_picked;
    }
    self.last_was_no_msg = true;
    picked
  }

  /// Returns the time left in the enclosing `within`, or the dilated
  /// single-expect default outside one.
  ///
  /// Mirrors `TestKitBase.remainingOrDefault`.
  pub(crate) fn remaining_or_default(&self) -> Duration {
    match *self.scope.borrow() {
      | Some(deadline) => deadline.saturating_duration_since(Instant::now()),
      | None => self.settings.dilated(self.settings.single_expect_default_timeout()),
    }
  }

  /// Waits for one message per entry in `classes` and returns them.
  ///
  /// Mirrors `internalExpectMsgAllClassOf` / `internalExpectMsgAllConformingOf`:
  /// it takes every message under one shared deadline first, then fails when a
  /// `class` matches no received message (missing) or a received message
  /// matches no `class` (unexpected), as `checkMissingAndUnexpected` does. It
  /// returns the received messages in arrival order. Pekko separates "equal
  /// class" from "conforming class"; Rust has no subtyping between the values a
  /// message carries, so both checks reduce to "the message has the tagged
  /// type".
  pub(crate) fn expect_msg_all_class_of<T: Any + Clone>(
    &mut self,
    max: Duration,
    classes: &[ClassOf<T>],
  ) -> DropOneByOne<Vec<T>> {
    // The messages and the clones belong to the kit until a public method returns them.
    let received = self.receive_n(classes.len(), max);
    let missing: Vec<&ClassOf<T>> =
      classes.iter().filter(|class| !received.iter().any(|message| class.matches(message.message()))).collect();
    let mut values = DropOneByOne(Vec::with_capacity(received.len()));
    let mut unexpected = Vec::new();
    for message in received.iter() {
      let found = message.message();
      match found.downcast_ref::<T>() {
        | Some(value) if classes.iter().any(|class| class.matches(found)) => values.push(value.clone()),
        | _ => unexpected.push(found),
      }
    }
    let missing_part = if missing.is_empty() { String::new() } else { format!("not found {missing:?} ") };
    let unexpected_part =
      if unexpected.is_empty() { String::new() } else { format!("found non-matching object(s) {unexpected:?}") };
    assert!(missing.is_empty() && unexpected.is_empty(), "{missing_part}{unexpected_part}");
    values
  }

  /// Waits until `max` for no message at all.
  ///
  /// Mirrors `TestKitBase.expectNoMsg_internal`. The queue is checked before
  /// the deadline, so a message already waiting fails the call even when `max`
  /// is zero, as `queue.peekFirst` does before Pekko enters its polling loop.
  /// The message that fails the call is taken off the queue, so the next call
  /// checks the following period, but `lastMessage` is left untouched because
  /// Pekko only calls `queue.pop()` here and never `receiveOne`.
  ///
  /// `max` is used as given. Unlike `expectMsg`, Pekko does not dilate the
  /// value of `expectNoMessage`; its own documentation says "Supplied value is
  /// not dilated".
  pub(crate) fn expect_no_message(&mut self, max: Duration) {
    let max = self.clamp(max);
    let start = Instant::now();
    let finish = start + max;
    loop {
      let received = self.queue.take_next();
      if let Some(received) = received.as_ref() {
        let elapsed = start.elapsed();
        panic!(
          "assertion failed: received unexpected message {:?} after {} millis",
          received.message(),
          elapsed.as_millis()
        );
      }
      let left = finish.saturating_duration_since(Instant::now());
      if left == Duration::ZERO {
        let mut budget = SETTLE_LIMIT;
        if self.settle(&mut budget) {
          continue;
        }
        self.last_was_no_msg = true;
        return;
      }
      if !self.system.run_one() {
        self.await_one(left.min(POLL_INTERVAL));
      }
    }
  }

  /// Waits until `pick` answers `Some(true)` for a message, dropping the ones
  /// before it for which it answers `Some(false)`.
  ///
  /// Mirrors `TestKitBase.fishForMessage`: a `None` of `pick` stands for a
  /// message that the partial function is not defined at, and fails the call. It
  /// shares one deadline across the
  /// whole call and hands the remaining time to `receiveOne` for each message,
  /// so every discarded message also updates `lastMessage`, and the call fails
  /// when the deadline passes before `pick` accepts a message.
  ///
  /// Each iteration measures the remaining time again, as `fishForMessage`
  /// does with `receiveOne(end - now)`. `receiveOne` still takes a message that
  /// is already queued even when the remaining time is zero, which is what
  /// Pekko's `pollFirst` does, so messages that are already waiting are never
  /// abandoned at the deadline.
  pub(crate) fn fish_for_message(
    &mut self,
    max: Duration,
    hint: &str,
    pick: impl Fn(&Message) -> Option<bool>,
  ) -> Message {
    let pick = UserValue::new(pick);
    let end = Instant::now() + max;
    let mut budget = SETTLE_LIMIT;
    loop {
      let remaining = end.saturating_duration_since(Instant::now());
      let received = self.receive_one_settling(remaining, &mut budget);
      let Some(received) = received.as_ref() else {
        panic!("timeout ({max:?}) during fishForMessage, hint: {hint}");
      };
      let found = received.message();
      match pick(found) {
        | Some(true) => return found.clone(),
        | Some(false) => {},
        | None => panic!("fishForMessage({hint}) found unexpected message {found:?}"),
      }
    }
  }

  /// Waits until `pick` accepts a message, returning what it picks.
  ///
  /// Mirrors `TestKitBase.fishForSpecificMessage`: like `fish_for_message`, it
  /// shares one deadline and updates `lastMessage` for each message it
  /// receives, and fails when the deadline passes before `pick` accepts one.
  /// The remaining time is measured again on each iteration, and a message
  /// that is already queued is still taken at the deadline.
  pub(crate) fn fish_for_specific_message<T>(
    &mut self,
    max: Duration,
    hint: &str,
    pick: impl Fn(&Message) -> Option<T>,
  ) -> T {
    let pick = UserValue::new(pick);
    let end = Instant::now() + max;
    let mut budget = SETTLE_LIMIT;
    loop {
      let remaining = end.saturating_duration_since(Instant::now());
      let received = self.receive_one_settling(remaining, &mut budget);
      let Some(received) = received.as_ref() else {
        panic!("timeout ({max:?}) during fishForSpecificMessage, hint: {hint}");
      };
      if let Some(value) = pick(received.message()) {
        return value;
      }
    }
  }

  /// Runs `assertion` until it stops failing or `max` has passed.
  ///
  /// Mirrors `TestKitBase.awaitAssert`: the last failure is thrown again, without
  /// another wait, when the next wait would reach the deadline
  /// (`TestKit.scala:344-354`), and the successful value is returned otherwise.
  /// Messages that arrive between attempts are delivered, so a probe can observe
  /// what the driven actors send.
  pub(crate) fn await_assert<T>(&mut self, max: Duration, interval: Duration, assertion: impl FnMut() -> T) -> T {
    let mut assertion = DropOneByOne(Some(assertion));
    let assertion = assertion.as_mut().expect("nobody else takes the function");
    let stop = Instant::now() + max;
    loop {
      let attempt = AssertUnwindSafe(&mut *assertion);
      match panic::catch_unwind(attempt) {
        | Ok(value) => return value,
        | Err(failure) => {
          let failure = UserValue::new(failure);
          if Instant::now() + interval >= stop {
            panic::resume_unwind(failure.into_inner());
          }
          let remaining = stop.saturating_duration_since(Instant::now());
          self.drive_for(remaining.min(interval));
        },
      }
    }
  }

  /// Runs `assertion` again and again until it stops failing or `max` has
  /// passed, mirroring ScalaTest's `Eventually`.
  ///
  /// The wait before the next attempt is `min(interval, remaining time)`, the
  /// same shape as `awaitCond`: a long interval cannot use up the whole budget
  /// after the first failure, and the last attempt still happens before the
  /// deadline.
  pub(crate) fn eventually(&mut self, max: Duration, interval: Duration, assertion: impl FnMut()) {
    let mut assertion = DropOneByOne(Some(assertion));
    let assertion = assertion.as_mut().expect("nobody else takes the function");
    let stop = Instant::now() + max;
    loop {
      let attempt = AssertUnwindSafe(&mut *assertion);
      match panic::catch_unwind(attempt) {
        | Ok(()) => return,
        | Err(failure) => {
          let failure = UserValue::new(failure);
          let remaining = stop.saturating_duration_since(Instant::now());
          if remaining == Duration::ZERO {
            panic::resume_unwind(failure.into_inner());
          }
          self.drive_for(remaining.min(interval));
        },
      }
    }
  }

  /// Waits until `condition` holds or `max` has passed.
  ///
  /// Mirrors `TestKitBase.awaitCond`: the condition is evaluated once before the
  /// first wait, so an already true condition returns without sleeping. The
  /// deadline runs on the monotonic clock and the actor system keeps running
  /// between evaluations, so a message that makes the condition true is
  /// delivered during the wait. The wait between two evaluations lasts
  /// `interval`, or the time left when that is shorter. A condition that never
  /// holds fails with a `timeout` assertion that carries `message`; a panic
  /// raised by the condition itself propagates.
  pub(crate) fn await_cond(
    &mut self,
    condition: impl FnMut() -> bool,
    max: Duration,
    interval: Duration,
    message: &str,
  ) {
    let mut condition = DropOneByOne(Some(condition));
    let condition = condition.as_mut().expect("nobody else takes the function");
    let stop = Instant::now() + max;
    loop {
      if condition() {
        return;
      }
      let remaining = stop.saturating_duration_since(Instant::now());
      assert!(remaining > Duration::ZERO, "timeout {max:?} expired: {message}");
      self.drive_for(remaining.min(interval));
    }
  }

  /// Returns the time left in the innermost `within` scope.
  ///
  /// Mirrors `TestKitBase.remaining`: the time left is measured against the
  /// monotonic clock and saturates to zero once the deadline has passed.
  ///
  /// # Panics
  ///
  /// Panics when no `within` scope surrounds the call.
  pub(crate) fn remaining(&self) -> Duration {
    let Some(deadline) = *self.scope.borrow() else {
      panic!("`remaining` may not be called outside of `within`");
    };
    deadline.saturating_duration_since(Instant::now())
  }

  /// Delivers messages of the system for `max`.
  ///
  /// Stands for the `Thread.sleep` of `awaitAssert` and `awaitCond`, which a
  /// `within` scope does not shorten (`TestKit.scala:309,352`).
  pub(crate) fn drive_for(&mut self, max: Duration) {
    let finish = Instant::now() + max;
    loop {
      if !self.system.run_one() {
        let left = finish.saturating_duration_since(Instant::now());
        if left == Duration::ZERO {
          return;
        }
        self.await_one(left.min(POLL_INTERVAL));
      }
      if Instant::now() >= finish {
        return;
      }
    }
  }

  /// Waits at most `max` for a message at the boundary and delivers one.
  fn await_one(&self, max: Duration) {
    if self.system.await_envelope(max) {
      self.system.run_one();
    }
  }

  /// Takes at most one message from the test actor, delivering messages of
  /// the system until one arrives or `max` passes.
  ///
  /// This is the one place that decides how a wait proceeds, mirroring
  /// `TestKitBase.receiveOne`:
  ///
  /// 1. Take a queued message if there is one.
  /// 2. If the deadline has passed, [`settle`](Self::settle) the system once
  ///    and take the message that settling queued, or report that nothing
  ///    arrived.
  /// 3. Otherwise deliver one message of the system, so an actor that runs on
  ///    the test thread queues its reply within the same call.
  /// 4. When nothing was ready, wait a short interval at the boundary and
  ///    deliver one message, then try again.
  ///
  /// Because the deadline is checked between single deliveries and settling
  /// is bounded, a wait ends on time even while another actor keeps sending.
  pub(crate) fn receive_one(&mut self, max: Duration) -> DropOneByOne<Option<ReceivedMessage>> {
    let mut budget = SETTLE_LIMIT;
    self.receive_one_settling(max, &mut budget)
  }

  /// Does what [`receive_one`](Self::receive_one) does, settling at most
  /// `budget` messages once the time is up and spending them from `budget`.
  ///
  /// A call that waits for several messages under one deadline shares one
  /// budget across its waits, so messages that keep arriving after the
  /// deadline cannot keep it settling.
  fn receive_one_settling(&mut self, max: Duration, budget: &mut usize) -> DropOneByOne<Option<ReceivedMessage>> {
    self.receive_one_unclamped(self.clamp(max), budget)
  }

  /// Does what [`receive_one_settling`](Self::receive_one_settling) does, and
  /// waits for `max` whatever a `within` scope has left.
  fn receive_one_unclamped(&mut self, max: Duration, budget: &mut usize) -> DropOneByOne<Option<ReceivedMessage>> {
    self.last_was_no_msg = false;
    let deadline = Instant::now().checked_add(max);
    loop {
      let received = self.queue.take_next();
      if received.is_some() {
        self.last_message = received.clone();
        return received;
      }
      let remaining = deadline.map(|stop| stop.saturating_duration_since(Instant::now()));
      if remaining == Some(Duration::ZERO) {
        if self.settle(budget) {
          continue;
        }
        self.last_message = DropOneByOne(None);
        return DropOneByOne(None);
      }
      if self.system.run_one() {
        continue;
      }
      let wait = remaining.map_or(POLL_INTERVAL, |left| left.min(POLL_INTERVAL));
      self.await_one(wait);
    }
  }

  /// Delivers the messages the system still holds, until the test actor has
  /// queued one, nothing is left, or `budget` is spent. Each delivery spends
  /// one from `budget`. Returns whether the queue of the test actor holds a message.
  ///
  /// Pekko's test actor runs on the calling-thread dispatcher, so a message
  /// sent to it is in the queue before `tell` returns, and a wait whose time
  /// is up still finds it. The port's test actor has a mailbox, so a wait
  /// whose time is up settles the system before it reports that nothing
  /// arrived. The limit keeps an actor that never stops sending from holding
  /// the wait past its deadline.
  fn settle(&self, budget: &mut usize) -> bool {
    while *budget > 0 && !self.queue.has_messages() {
      if !self.system.run_one() {
        break;
      }
      *budget -= 1;
    }
    self.queue.has_messages()
  }

  /// Starts a child of the test actor.
  pub(crate) fn child_actor_of(&mut self, props: Props, name: Option<&str>, strategy: SupervisorStrategy) -> ActorRef {
    let parent = self.test_actor();
    self.system.spawn_child(&parent, props, name, strategy)
  }

  /// Has the test actor watch `target`.
  ///
  /// Mirrors `TestKitBase.watch`, which tells the test actor `Watch`: the
  /// test actor watches once it has handled the messages sent before, and a
  /// stopped one leaves the request to dead letters.
  pub(crate) fn watch(&mut self, target: &ActorRef) {
    self.test_actor.tell(Watch::new(target.clone()), self.test_actor.no_sender());
  }

  /// Has the test actor stop watching `target`.
  ///
  /// Mirrors `TestKitBase.unwatch`, which tells the test actor `UnWatch`.
  pub(crate) fn unwatch(&mut self, target: &ActorRef) {
    self.test_actor.tell(UnWatch::new(target.clone()), self.test_actor.no_sender());
  }
}

/// Starts the test actor named `name` below `/system`, queueing into `queue`.
///
/// The actor runs on the calling-thread dispatcher when the system knows it,
/// as Pekko's `testActor` does (`TestKit.scala:188-198`), so a message sent
/// to it is queued before `tell` returns. A system built without the
/// testkit's dispatchers has no such dispatcher; there the actor runs on the
/// default one, and a wait delivers what the system holds.
fn spawn_test_actor(
  system: &WeakActorSystem,
  name: &str,
  queue: Arc<TestActorQueue>,
  calling_thread: bool,
) -> ActorRef {
  let props = TestActor::props(queue);
  let props = if calling_thread { props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID) } else { props };
  system.system_actor_of(props, name).unwrap_or_else(|error| panic!("the test actor {name} could not start: {error}"))
}
