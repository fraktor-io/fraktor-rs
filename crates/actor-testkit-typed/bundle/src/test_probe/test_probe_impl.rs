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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed test probe.

use super::TestProbe;
use std::{
  any::type_name,
  collections::VecDeque,
  fmt::{self, Debug},
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard, PoisonError,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal, Terminated},
};
use fraktor_testkit::test_kit::TestKit as ClassicTestKit;

use crate::{
  fishing_outcome::FishingOutcome,
  system_driver::SystemDriver,
  test_kit_settings::TestKitSettings,
  test_probe::{probe_command::ProbeCommand, probe_message::ProbeMessage, probe_ref::ProbeRef},
};

/// The name a probe's actor takes when the test gives none.
const DEFAULT_PROBE_NAME: &str = "testProbe";

/// How long `await_assert` waits between attempts when the test names no
/// interval.
const DEFAULT_AWAIT_ASSERT_INTERVAL: Duration = Duration::from_millis(100);

impl<M: Send + Debug + 'static> TestProbe<M> {
  /// Creates a probe in `system`.
  ///
  /// Mirrors `TestProbe()(system)`.
  pub fn new<S: Send + 'static>(system: &ActorSystem<S>) -> Self {
    Self::named(system, DEFAULT_PROBE_NAME)
  }

  /// Creates a probe in `system` whose actor is named after `name`.
  ///
  /// Mirrors `TestProbe(name)(system)`.
  ///
  /// # Panics
  ///
  /// Panics when the system refuses the probe's actor, as when it has
  /// terminated.
  pub fn named<S: Send + 'static>(system: &ActorSystem<S>, name: &str) -> Self {
    Self::with_settings(system, name, TestKitSettings::new())
  }

  /// Creates a probe as [`Self::named`] does, waiting with `settings`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::named`] does.
  pub fn with_settings<S: Send + 'static>(system: &ActorSystem<S>, name: &str, settings: TestKitSettings) -> Self {
    let queue: Arc<Mutex<DropOneByOne<VecDeque<ProbeMessage<M>>>>> = Arc::default();
    let terminations: Arc<Mutex<VecDeque<Terminated>>> = Arc::default();
    let actor_name = format!("{name}-{}", ClassicTestKit::next_test_actor_id());
    let actor = system
      .system_actor_of(test_actor(Arc::clone(&queue), Arc::clone(&terminations)), &actor_name)
      .unwrap_or_else(|error| panic!("{error}"));
    let reference = ActorRef::new(Arc::new(ProbeRef::new(actor.clone())));
    let driver = SystemDriver::new(system.classic().downgrade());
    Self {
      actor,
      reference,
      queue,
      terminations,
      driver,
      settings,
      within_end: Mutex::new(None),
      last_was_no_message: AtomicBool::new(false),
    }
  }

  /// Returns the reference that sends messages to this probe.
  ///
  /// Mirrors `TestProbe.ref`.
  pub fn actor_ref(&self) -> &ActorRef<M> {
    &self.reference
  }

  /// Waits for the next message for the single-expect default, and returns
  /// it when it equals `expected`.
  ///
  /// Mirrors `TestProbe.expectMessage(obj)`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time, or the next one is another. The
  /// failure names the type of a message that is no `M`.
  pub fn expect_message(&self, expected: M) -> M
  where
    M: PartialEq,
  {
    self.expect_message_for(self.remaining_or_default(), expected)
  }

  /// Waits for the next message for at most `max`, dilated, and returns it
  /// when it equals `expected`.
  ///
  /// Mirrors `TestProbe.expectMessage(max, obj)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::expect_message`] does.
  pub fn expect_message_within(&self, max: Duration, expected: M) -> M
  where
    M: PartialEq,
  {
    self.expect_message_for(self.settings.dilated(max), expected)
  }

  /// Mirrors `TestProbeImpl.expectMessage_internal`, with `max` already
  /// dilated.
  fn expect_message_for(&self, max: Duration, expected: M) -> M
  where
    M: PartialEq,
  {
    // Both messages belong to the probe until the call returns.
    let expected = UserValue::new(expected);
    let mut received = self.receive_one(max);
    if matches!(&*received, Some(ProbeMessage::Typed(message)) if *message == *expected) {
      return ProbeMessage::take_typed(&mut received).expect("the message is one of the probe");
    }
    match received.as_ref() {
      | Some(message) => panic!("expected {:?}, found {message:?}", *expected),
      | None => panic!("timeout ({max:?}) during expectMessage while waiting for {:?}", *expected),
    }
  }

  /// Waits for the next message for the single-expect default, and returns
  /// it.
  ///
  /// Mirrors `TestProbe.receiveMessage()`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time, or the next one is no `M`.
  pub fn receive_message(&self) -> M {
    self.receive_message_for(self.remaining_or_default())
  }

  /// Waits for the next message for at most `max`, dilated, and returns it.
  ///
  /// Mirrors `TestProbe.receiveMessage(max)`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time, or the next one is no `M`.
  pub fn receive_message_within(&self, max: Duration) -> M {
    self.receive_message_for(self.settings.dilated(max))
  }

  /// Mirrors `TestProbeImpl.receiveMessage_internal`, with `max` already
  /// dilated. Pekko returns a message of another type, and the test fails as it
  /// casts it. Here the call fails.
  fn receive_message_for(&self, max: Duration) -> M {
    let mut received = self.receive_one(max);
    if let Some(message) = ProbeMessage::take_typed(&mut received) {
      return message;
    }
    match received.as_ref() {
      | Some(other) => {
        panic!("Received {other:?} during receiveMessage while waiting for a message of type {}", type_name::<M>())
      },
      | None => panic!("Timeout ({max:?}) during receiveMessage while waiting for message."),
    }
  }

  /// Waits for the next `n` messages, all within the single-expect default,
  /// and returns them.
  ///
  /// Mirrors `TestProbe.receiveMessages(n)`.
  ///
  /// # Panics
  ///
  /// Panics when fewer than `n` messages arrive in time, or one of them is no
  /// `M`.
  pub fn receive_messages(&self, n: usize) -> Vec<M> {
    self.receive_messages_for(n, self.remaining_or_default()).into_inner()
  }

  /// Waits for the next `n` messages, all within `max`, dilated, and
  /// returns them.
  ///
  /// Mirrors `TestProbe.receiveMessages(n, max)`.
  ///
  /// # Panics
  ///
  /// Panics when fewer than `n` messages arrive in time, or one of them is no
  /// `M`.
  pub fn receive_messages_within(&self, n: usize, max: Duration) -> Vec<M> {
    self.receive_messages_for(n, self.settings.dilated(max)).into_inner()
  }

  /// Mirrors `TestProbeImpl.receiveMessages_internal`, with `max` already
  /// dilated.
  fn receive_messages_for(&self, n: usize, max: Duration) -> DropOneByOne<Vec<M>> {
    let stop = Instant::now() + max;
    // The messages belong to the probe until the call returns.
    let mut received = DropOneByOne(Vec::new());
    for got in 0..n {
      let timeout = stop.saturating_duration_since(Instant::now());
      let mut next = self.receive_one(timeout);
      let Some(message) = ProbeMessage::take_typed(&mut next) else {
        match next.as_ref() {
          | Some(other) => panic!("received {other:?} while expecting {n} messages (got {got})"),
          | None => panic!("timeout ({max:?}) while expecting {n} messages (got {got})"),
        }
      };
      received.push(message);
    }
    received
  }

  /// Checks that no message arrives for the expect-no-message default.
  ///
  /// Mirrors `TestProbe.expectNoMessage()`.
  ///
  /// # Panics
  ///
  /// Panics when a message arrives.
  pub fn expect_no_message(&self) {
    self.expect_no_message_for(self.settings.expect_no_message_default_timeout());
  }

  /// Checks that no message arrives for `max`.
  ///
  /// Mirrors `TestProbe.expectNoMessage(max)`, which does not dilate `max`.
  ///
  /// # Panics
  ///
  /// Panics when a message arrives.
  pub fn expect_no_message_within(&self, max: Duration) {
    self.expect_no_message_for(max);
  }

  /// Watches `actor` and waits for the single-expect default for it to stop.
  ///
  /// Mirrors `TestProbe.expectTerminated(actorRef)`.
  ///
  /// # Panics
  ///
  /// Panics when no actor stops in time, or another watched actor stops
  /// first.
  pub fn expect_terminated<U: 'static>(&self, actor: &ActorRef<U>) {
    self.expect_terminated_for(actor, self.remaining_or_default());
  }

  /// Watches `actor` and waits for at most `max`, dilated, for it to stop.
  ///
  /// Mirrors `TestProbe.expectTerminated(actorRef, max)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::expect_terminated`] does.
  pub fn expect_terminated_within<U: 'static>(&self, actor: &ActorRef<U>, max: Duration) {
    self.expect_terminated_for(actor, self.settings.dilated(max));
  }

  /// Mirrors `TestProbeImpl.expectTerminated_internal`, with `max` already
  /// dilated. Each call watches `actor` again, as the original's sends
  /// `WatchActor` each time.
  fn expect_terminated_for<U: 'static>(&self, actor: &ActorRef<U>, max: Duration) {
    self.actor.tell(ProbeCommand::Watch(actor.to_nothing()));
    let terminations = &self.terminations;
    self.driver.run_until(max, || !lock(terminations).is_empty());
    let Some(terminated) = lock(terminations).pop_front() else {
      panic!("timeout ({max:?}) during expectTerminated waiting for actor [{}] to stop", actor.path());
    };
    assert!(
      terminated.actor_ref() == actor,
      "expected [{}] to stop, but saw [{}] stop",
      actor.path(),
      terminated.actor_ref().path()
    );
  }

  /// Returns the time left in the innermost enclosing `within` block, or the
  /// single-expect default outside of one.
  ///
  /// Mirrors `TestProbe.remainingOrDefault`.
  pub fn remaining_or_default(&self) -> Duration {
    self.remaining_or(self.settings.single_expect_default_timeout())
  }

  /// Returns the time left in the innermost enclosing `within` block.
  ///
  /// Mirrors `TestProbe.remaining`.
  ///
  /// # Panics
  ///
  /// Panics outside of a `within` block.
  pub fn remaining(&self) -> Duration {
    match self.within_end() {
      | Some(end) => end.saturating_duration_since(Instant::now()),
      | None => panic!("`remaining` may not be called outside of `within`"),
    }
  }

  /// Returns the time left in the innermost enclosing `within` block, or
  /// `duration` outside of one.
  ///
  /// Mirrors `TestProbe.remainingOr(duration)`.
  pub fn remaining_or(&self, duration: Duration) -> Duration {
    self.within_end().map_or(duration, |end| end.saturating_duration_since(Instant::now()))
  }

  /// Runs `f` and checks that it took at least `min` and at most `max`,
  /// dilated. The waits in `f` that take no time limit wait for what is left
  /// of `max`, and `within` blocks nest.
  ///
  /// Mirrors `TestProbe.within(min, max)(f)`, which does not dilate `min`.
  ///
  /// # Panics
  ///
  /// Panics when an enclosing `within` block has less than `min` left, when
  /// `f` panics, or when `f` took less than `min` or longer than `max`. A
  /// block whose last check was an [`Self::expect_no_message`] that saw
  /// nothing may take longer than `max`.
  pub fn within<T>(&self, min: Duration, max: Duration, f: impl FnOnce() -> T) -> T {
    self.within_for(min, self.settings.dilated(max), f)
  }

  /// Runs `f` as [`Self::within`] does with no lower bound.
  ///
  /// Mirrors `TestProbe.within(max)(f)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::within`] does.
  pub fn within_max<T>(&self, max: Duration, f: impl FnOnce() -> T) -> T {
    self.within_for(Duration::ZERO, self.settings.dilated(max), f)
  }

  /// Mirrors `TestProbeImpl.within_internal`, with `max` already dilated.
  fn within_for<T>(&self, min: Duration, max: Duration, f: impl FnOnce() -> T) -> T {
    // The block may own values of the test, whose drops must not end the
    // process while a failure unwinds that keeps it from running.
    let f = UserValue::new(f);
    let start = Instant::now();
    let end = self.within_end();
    if let Some(end) = end {
      // The original's `end - start` goes negative once the enclosing block
      // has run out, and then fails even a `min` of zero.
      assert!(end >= start, "required min time {min:?} not possible, only -{:?} left", start - end);
    }
    let rem = end.map(|end| end - start);
    if let Some(rem) = rem {
      assert!(rem >= min, "required min time {min:?} not possible, only {rem:?} left");
    }
    self.last_was_no_message.store(false, Ordering::Relaxed);
    let max_diff = rem.map_or(max, |rem| max.min(rem));
    let prev_end = lock(&self.within_end).replace(start + max_diff);
    let result = catch_unwind(AssertUnwindSafe(|| f.into_inner()()));
    *lock(&self.within_end) = prev_end;
    // The value belongs to the probe until the call returns.
    let mut value = DropOneByOne(Some(result.unwrap_or_else(|failure| resume_unwind(failure))));
    let diff = start.elapsed();
    assert!(min <= diff, "block took {diff:?}, should at least have been {min:?}");
    if !self.last_was_no_message.load(Ordering::Relaxed) {
      assert!(diff <= max_diff, "block took {diff:?}, exceeding {max_diff:?}");
    }
    value.take().expect("nobody else takes the value")
  }

  fn within_end(&self) -> Option<Instant> {
    *lock(&self.within_end)
  }

  /// Takes messages for at most `max`, dilated, and hands each to `fisher`
  /// until it completes, then returns the messages it collected in the order
  /// they arrived.
  ///
  /// Mirrors `TestProbe.fishForMessage(max, hint)(fisher)`; the original's
  /// `fishForMessage(max)(fisher)` is this with an empty `hint`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in what is left of `max`, `fisher`
  /// returns [`FishingOutcome::Fail`], or a message is no `M`, which `fisher`
  /// cannot look at.
  pub fn fish_for_message(&self, max: Duration, hint: &str, mut fisher: impl FnMut(&M) -> FishingOutcome) -> Vec<M> {
    let fisher = DropOneByOne(Some(move |message: &M, _: &[M]| fisher(message)));
    self.fish_for_message_for(self.settings.dilated(max), hint, fisher).into_inner()
  }

  /// Fishes as [`Self::fish_for_message`] does with a `fisher` that answers
  /// only the messages it matches.
  ///
  /// Mirrors `TestProbe.fishForMessagePF(max, hint)(fisher)`; the original's
  /// `fishForMessagePF(max)(fisher)` is this with an empty `hint`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::fish_for_message`] does, and when `fisher` matches
  /// no outcome to a message (returns `None`).
  pub fn fish_for_message_pf(
    &self,
    max: Duration,
    hint: &str,
    fisher: impl FnMut(&M) -> Option<FishingOutcome>,
  ) -> Vec<M> {
    let mut fisher = DropOneByOne(Some(fisher));
    let fisher = fisher.as_mut().expect("nobody else takes the function");
    let fisher = DropOneByOne(Some(move |message: &M, seen: &[M]| {
      fisher(message).unwrap_or_else(|| {
        panic!("Unexpected message {message:?} while fishing for messages, seen messages {seen:?}, hint: {hint}")
      })
    }));
    self.fish_for_message_for(self.settings.dilated(max), hint, fisher).into_inner()
  }

  /// Mirrors `TestProbeImpl.fishForMessage_internal`, with `max` already
  /// dilated. `fisher` also sees the messages collected so far, for the
  /// failure the partial form names.
  /// It may own values of the test, whose drops must not end the process while
  /// a failure unwinds.
  fn fish_for_message_for(
    &self,
    max: Duration,
    hint: &str,
    mut fisher: DropOneByOne<Option<impl FnMut(&M, &[M]) -> FishingOutcome>>,
  ) -> DropOneByOne<Vec<M>> {
    let fisher = fisher.as_mut().expect("nobody else takes the function");
    let mut timeout = max;
    // The messages belong to the probe until the call returns, also while
    // `fisher` looks at one of them.
    let mut seen = DropOneByOne(Vec::new());
    loop {
      let start = Instant::now();
      // Once the time is up the original only polls what is already queued
      // (`receiveOne_internal` with a non-positive time), so fishing ends when
      // the queue runs dry even while actors keep sending.
      let mut received = if timeout.is_zero() { self.poll_one() } else { self.receive_one(timeout) };
      let message = match received.as_ref() {
        | Some(ProbeMessage::Typed(message)) => message,
        | Some(other) => {
          panic!("Unexpected message {other:?} while fishing for messages, seen messages {:?}, hint: {hint}", seen.0)
        },
        | None => panic!("timeout ({max:?}) during fishForMessage, seen messages {:?}, hint: {hint}", seen.0),
      };
      match fisher(message, &seen) {
        | FishingOutcome::Complete => {
          seen.extend(ProbeMessage::take_typed(&mut received));
          return seen;
        },
        | FishingOutcome::Fail(error) => panic!("{error}, hint: {hint}"),
        | FishingOutcome::Continue => seen.extend(ProbeMessage::take_typed(&mut received)),
        | FishingOutcome::ContinueAndIgnore => {},
      }
      timeout = timeout.saturating_sub(start.elapsed());
    }
  }

  /// Runs `assertion` every `interval` until it stops panicking, and returns
  /// what it returned. When `max`, dilated, passes first, the last panic
  /// goes on.
  ///
  /// Mirrors `TestProbe.awaitAssert(a, max, interval)`, which does not dilate
  /// `interval`.
  ///
  /// # Panics
  ///
  /// Panics with the last panic of `assertion` when it still panics at the
  /// deadline.
  pub fn await_assert<T>(&self, max: Duration, interval: Duration, assertion: impl FnMut() -> T) -> T {
    self.await_assert_for(self.settings.dilated(max), interval, assertion)
  }

  /// Runs `assertion` as [`Self::await_assert`] does, every 100 ms.
  ///
  /// Mirrors `TestProbe.awaitAssert(a, max)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::await_assert`] does.
  pub fn await_assert_within<T>(&self, max: Duration, assertion: impl FnMut() -> T) -> T {
    self.await_assert_for(self.settings.dilated(max), DEFAULT_AWAIT_ASSERT_INTERVAL, assertion)
  }

  /// Runs `assertion` as [`Self::await_assert`] does, every 100 ms, for what
  /// [`Self::remaining_or_default`] returns.
  ///
  /// Mirrors `TestProbe.awaitAssert(a)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::await_assert`] does.
  pub fn await_assert_default<T>(&self, assertion: impl FnMut() -> T) -> T {
    self.await_assert_for(self.remaining_or_default(), DEFAULT_AWAIT_ASSERT_INTERVAL, assertion)
  }

  /// Mirrors `TestProbeImpl.awaitAssert_internal`, with `max` already
  /// dilated. Between attempts it delivers the system's messages instead of
  /// sleeping, as the other waits of the probe do.
  /// `assertion` and the payloads of its panics may own values of the test,
  /// whose drops must not end the process while a failure unwinds.
  fn await_assert_for<T>(&self, max: Duration, interval: Duration, assertion: impl FnMut() -> T) -> T {
    let mut assertion = DropOneByOne(Some(assertion));
    let assertion = assertion.as_mut().expect("nobody else takes the function");
    let stop = Instant::now() + max;
    loop {
      match catch_unwind(AssertUnwindSafe(&mut *assertion)) {
        | Ok(value) => return value,
        | Err(failure) => {
          let failure = UserValue::new(failure);
          // The original gives up before a sleep that would pass `stop`, as its
          // actors have run on other threads meanwhile. Here they run only
          // while the probe drives them, so the probe drives them for what is
          // left before `stop`, at most `interval`, and tries once more before
          // it gives up.
          let remaining = stop.saturating_duration_since(Instant::now());
          if remaining.is_zero() {
            resume_unwind(failure.into_inner());
          }
          self.driver.run_until(remaining.min(interval), || false);
        },
      }
    }
  }

  /// Stops the probe's actor.
  ///
  /// Mirrors `TestProbe.stop()`.
  pub fn stop(&self) {
    self.actor.tell(ProbeCommand::Stop);
  }

  fn expect_no_message_for(&self, max: Duration) {
    let received = self.receive_one(max);
    if let Some(message) = received.as_ref() {
      panic!("Received unexpected message {message:?}");
    }
    self.last_was_no_message.store(true, Ordering::Relaxed);
  }

  /// Takes the next queued message without delivering any.
  ///
  /// Mirrors `TestProbeImpl.receiveOne_internal(Duration.Zero)`.
  fn poll_one(&self) -> DropOneByOne<Option<ProbeMessage<M>>> {
    let message = DropOneByOne(lock(&self.queue).pop_front());
    self.last_was_no_message.store(false, Ordering::Relaxed);
    message
  }

  /// Takes the next message, waiting for at most `max`. It belongs to the
  /// probe until a public call returns it.
  ///
  /// Mirrors `TestProbeImpl.receiveOne_internal`.
  fn receive_one(&self, max: Duration) -> DropOneByOne<Option<ProbeMessage<M>>> {
    let queue = &self.queue;
    self.driver.run_until(max, || !lock(queue).is_empty());
    let message = DropOneByOne(lock(queue).pop_front());
    self.last_was_no_message.store(false, Ordering::Relaxed);
    message
  }
}

/// Returns the behavior of a probe's actor.
///
/// Mirrors `TestProbeImpl.testActor`.
fn test_actor<M: Send + 'static>(
  queue: Arc<Mutex<DropOneByOne<VecDeque<ProbeMessage<M>>>>>,
  terminations: Arc<Mutex<VecDeque<Terminated>>>,
) -> Behavior<ProbeCommand<M>> {
  Behaviors::receive_with_signal(
    move |context, command| match command {
      | ProbeCommand::Message(message) => {
        lock(&queue).push_back(message);
        Behaviors::same()
      },
      | ProbeCommand::Watch(actor) => {
        context.watch(&actor);
        Behaviors::same()
      },
      | ProbeCommand::Stop => Behaviors::stopped(),
    },
    move |_, signal| match signal {
      | Signal::Terminated(terminated) => {
        lock(&terminations).push_back(terminated.clone());
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<M: 'static> Debug for TestProbe<M> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "TestProbe({:?})", self.reference)
  }
}
