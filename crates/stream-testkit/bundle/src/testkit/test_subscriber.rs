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

//! `TestSubscriber` manual and convenience probes (`StreamTestKit.scala:382-1091`).
//!
//! Each wait is scaled by `FRAKTOR_TEST_TIME_FACTOR` inside the probe, whether it has the default
//! timeout or an explicit one (`TestKit.scala:275-280`). Callers pass durations that are not dilated.

use std::{
  collections::VecDeque,
  fmt, iter,
  panic::panic_any,
  sync::{Condvar, Mutex},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  error::StreamError,
  sync::Arc,
};

use super::{time_factor::dilated, SubscriberEvent};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

struct ProbeState<T> {
  events: DropOneByOne<VecDeque<SubscriberEvent<T>>>,
  subscription: Option<Arc<dyn Subscription>>,
}

/// Probe implementing [`Subscriber`] for testing stream outputs (`StreamTestKit.scala`).
pub struct TestSubscriber<T> {
  state: Mutex<ProbeState<T>>,
  notify: Condvar,
}

impl<T: Send + 'static> TestSubscriber<T> {
  /// Creates a manual probe (`TestSubscriber.manualProbe`).
  #[must_use]
  pub fn manual_probe() -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(ProbeState { events: DropOneByOne(VecDeque::new()), subscription: None }),
      notify: Condvar::new(),
    })
  }

  /// Creates a convenience probe (`TestSubscriber.probe`).
  #[must_use]
  pub fn probe() -> Arc<Self> {
    Self::manual_probe()
  }

  /// Pops and returns the next raw [`SubscriberEvent`], waiting up to the dilated `timeout`.
  ///
  /// # Panics
  ///
  /// Panics if no [`SubscriberEvent`] arrives within the dilated `timeout`.
  pub fn expect_event_within(&self, timeout: Duration) -> SubscriberEvent<T> {
    let timeout = dilated(timeout);
    self
      .poll_event(timeout)
      .into_inner()
      .unwrap_or_else(|| panic!("timeout ({timeout:?}) during expectMsg while waiting for SubscriberEvent"))
  }

  /// Pops and returns the next raw [`SubscriberEvent`], waiting up to the dilated default timeout.
  pub fn expect_event(&self) -> SubscriberEvent<T> {
    self.expect_event_within(DEFAULT_TIMEOUT)
  }

  /// Pops events in order until the queue is empty and the dilated `max` is over (`receiveWhile(max)` with
  /// a function that is defined for every event, `StreamTestKit.scala:875-879`).
  ///
  /// `max` bounds the wait on an empty queue, not the whole call. Events that are already queued are taken
  /// even when no time is left, so `Duration::ZERO` drains the queue, and the call goes on for as long as a
  /// producer keeps the queue nonempty. Pekko's `receiveWithin` ends in the same way
  /// (`StreamTestKit.scala:897-903`, `TestKit.scala:786-815`, `TestKit.scala:844-849`).
  pub fn receive_within(&self, max: Duration) -> Vec<SubscriberEvent<T>> {
    let deadline = Instant::now() + dilated(max);
    iter::from_fn(|| self.poll_event(deadline.saturating_duration_since(Instant::now())).into_inner()).collect()
  }

  /// Expects `OnSubscribe`, stores the subscription on the probe, and returns it.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or the next event is not
  /// `SubscriberEvent::OnSubscribe`.
  pub fn expect_subscription(&self) -> Arc<dyn Subscription> {
    self.expect_subscription_within(DEFAULT_TIMEOUT)
  }

  fn expect_subscription_within(&self, timeout: Duration) -> Arc<dyn Subscription> {
    let event = UserValue::new(self.expect_event_within(timeout));
    let SubscriberEvent::OnSubscribe(sub) = &*event else {
      panic!("expected OnSubscribe event");
    };
    let prev = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscription.replace(sub.clone())
    };
    drop(prev);
    sub.clone()
  }

  /// Ensures a subscription was obtained (waiting for `OnSubscribe` if needed) and calls `request(n)`.
  ///
  /// # Panics
  ///
  /// Panics if the subscription returns an error from `request`. If the probe has no subscription yet,
  /// it also panics if the next event is not `OnSubscribe` or the default timeout expires.
  pub fn request(&self, n: i64) -> &Self {
    let sub = self.ensure_subscription(DEFAULT_TIMEOUT);
    sub.request(n).expect("request");
    self
  }

  /// Ensures a subscription was obtained and calls `cancel()`.
  ///
  /// # Panics
  ///
  /// Panics if the subscription returns an error from `cancel`. If the probe has no subscription yet,
  /// it also panics if the next event is not `OnSubscribe` or the default timeout expires.
  pub fn cancel(&self) -> &Self {
    let sub = self.ensure_subscription(DEFAULT_TIMEOUT);
    sub.cancel().expect("cancel");
    self
  }

  /// Asserts that `OnComplete` is the next event.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or the next event is not
  /// `SubscriberEvent::OnComplete`.
  pub fn expect_complete(&self) -> &Self {
    self.consume_head_subscription();
    match &*UserValue::new(self.expect_event()) {
      | SubscriberEvent::OnComplete => self,
      | SubscriberEvent::OnNext(_) => panic!("expected OnComplete, got OnNext"),
      | SubscriberEvent::OnError(err) => panic!("expected OnComplete, got OnError({err})"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnComplete, got OnSubscribe"),
    }
  }

  /// Asserts that `OnError` is the next event and returns the [`StreamError`].
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or the next event is not
  /// `SubscriberEvent::OnError`.
  pub fn expect_error(&self) -> StreamError {
    self.consume_head_subscription();
    match &*UserValue::new(self.expect_event()) {
      | SubscriberEvent::OnError(err) => err.clone(),
      | SubscriberEvent::OnNext(_) => panic!("expected OnError, got OnNext"),
      | SubscriberEvent::OnComplete => panic!("expected OnError, got OnComplete"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnError, got OnSubscribe"),
    }
  }

  /// Asserts that the next event is `OnNext` matching `pf`, returning its mapped value
  /// (`TestSubscriber.ManualProbe#expectNextPF`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout, the next event is not
  /// `SubscriberEvent::OnNext`, or `pf` returns `None`.
  pub fn expect_next_pf<R>(&self, pf: impl FnOnce(&T) -> Option<R>) -> R {
    self.expect_next_with_timeout_pf(DEFAULT_TIMEOUT, pf)
  }

  /// Asserts that `OnNext` matching `pf` arrives within the dilated `max`, returning its mapped value
  /// (`TestSubscriber.ManualProbe#expectNextWithTimeoutPF`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives within the dilated `max`, the next event is not `SubscriberEvent::OnNext`, or
  /// `pf` returns `None`.
  pub fn expect_next_with_timeout_pf<R>(&self, max: Duration, pf: impl FnOnce(&T) -> Option<R>) -> R {
    const HINT: &str = "message matching partial function";
    self.consume_head_subscription();
    let max = dilated(max);
    let event = self.poll_event(max);
    let Some(event) = event.as_ref() else { panic!("timeout ({max:?}) during expectMsg: {HINT}") };
    let unexpected = match event {
      | SubscriberEvent::OnNext(elem) => match pf(elem) {
        | Some(mapped) => return mapped,
        | None => "OnNext",
      },
      | SubscriberEvent::OnComplete => "OnComplete",
      | SubscriberEvent::OnError(_) => "OnError",
      | SubscriberEvent::OnSubscribe(_) => "OnSubscribe",
    };
    panic!("expected: {HINT} but got unexpected message {unexpected}")
  }

  /// Asserts that `OnNext` matching `pf` arrives within the default timeout and returns the probe
  /// for chaining (`TestSubscriber.ManualProbe#expectNextChainingPF`).
  ///
  /// # Panics
  ///
  /// Panics under the same conditions as [`Self::expect_next_pf`].
  pub fn expect_next_chaining_pf<R>(&self, pf: impl FnOnce(&T) -> Option<R>) -> &Self {
    self.expect_next_chaining_with_timeout_pf(DEFAULT_TIMEOUT, pf)
  }

  /// Asserts that `OnNext` matching `pf` arrives within the dilated `max` and returns the probe for chaining
  /// (`TestSubscriber.ManualProbe#expectNextChainingPF(max, f)`).
  ///
  /// # Panics
  ///
  /// Panics under the same conditions as [`Self::expect_next_with_timeout_pf`].
  pub fn expect_next_chaining_with_timeout_pf<R>(&self, max: Duration, pf: impl FnOnce(&T) -> Option<R>) -> &Self {
    let _mapped: R = self.expect_next_with_timeout_pf(max, pf);
    self
  }

  /// Asserts no pending events are queued on this probe.
  ///
  /// # Panics
  ///
  /// Panics if one or more events are queued on this probe.
  pub fn expect_no_message(&self) {
    let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    assert!(guard.events.is_empty(), "expected no message, but {} event(s) were queued", guard.events.len());
  }

  /// Requests all elements and collects them until completion
  /// (`TestSubscriber.ManualProbe#toStrict`). The deadline is `at_most` from now, and each wait takes
  /// up to the dilated time that is left until then (`StreamTestKit.scala:919-942`).
  ///
  /// # Panics
  ///
  /// Panics if waiting for a subscription or event exceeds the dilated time that is left, or if
  /// `SubscriberEvent::OnError` is received before completion. The latter carries
  /// a `(String, StreamError)` panic payload with the diagnostic and the original cause.
  pub fn to_strict(&self, at_most: Duration) -> Vec<T>
  where
    T: fmt::Debug,
  {
    let deadline = Instant::now() + at_most;
    let sub = self.ensure_subscription(deadline.saturating_duration_since(Instant::now()));
    sub.request(i64::MAX).expect("request");
    let mut collected = DropOneByOne(Vec::new());
    loop {
      match self.expect_event_within(deadline.saturating_duration_since(Instant::now())) {
        | SubscriberEvent::OnNext(elem) => collected.push(elem),
        | SubscriberEvent::OnComplete => return collected.into_inner(),
        | SubscriberEvent::OnError(err) => {
          let message = format!(
            "toStrict received OnError while draining stream! Accumulated elements: {:?}, cause: {err}",
            collected.0
          );
          eprintln!("{message}");
          panic_any((message, err));
        },
        | SubscriberEvent::OnSubscribe(_) => {},
      }
    }
  }

  /// Takes the next event. It belongs to the probe until a public call returns it.
  fn poll_event(&self, timeout: Duration) -> DropOneByOne<Option<SubscriberEvent<T>>> {
    let deadline = Instant::now() + timeout;
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    loop {
      if let Some(event) = guard.events.pop_front() {
        return DropOneByOne(Some(event));
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
        return DropOneByOne(None);
      }
      let (next_guard, _) = self.notify.wait_timeout(guard, remaining).unwrap_or_else(|e| e.into_inner());
      guard = next_guard;
    }
  }

  fn ensure_subscription(&self, timeout: Duration) -> Arc<dyn Subscription> {
    let existing = {
      let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscription.clone()
    };
    if let Some(sub) = existing {
      return sub;
    }
    self.expect_subscription_within(timeout)
  }

  fn consume_head_subscription(&self) {
    let prev = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      if matches!(guard.events.front(), Some(SubscriberEvent::OnSubscribe(_))) {
        if let Some(SubscriberEvent::OnSubscribe(sub)) = guard.events.pop_front() {
          guard.subscription.replace(sub)
        } else {
          None
        }
      } else {
        None
      }
    };
    drop(prev);
  }
}

impl<T: Send + PartialEq + fmt::Debug + 'static> TestSubscriber<T> {
  /// Asserts that `OnNext(expected)` is the next event.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout, the next event is not
  /// `SubscriberEvent::OnNext`, or the element does not equal `expected`.
  pub fn expect_next(&self, expected: T) -> &Self {
    let expected = UserValue::new(expected);
    self.consume_head_subscription();
    match &*UserValue::new(self.expect_event()) {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(*actual, *expected, "expected OnNext({:?}), got OnNext({actual:?})", *expected);
        self
      },
      | SubscriberEvent::OnComplete => panic!("expected OnNext({:?}), got OnComplete", *expected),
      | SubscriberEvent::OnError(err) => panic!("expected OnNext({:?}), got OnError({err})", *expected),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext({:?}), got OnSubscribe", *expected),
    }
  }

  /// Collects and returns the next `count` elements from `OnNext` events.
  ///
  /// # Panics
  ///
  /// Panics if waiting for an event times out or a non-`OnNext` event arrives before `count`
  /// elements are collected.
  pub fn expect_next_n(&self, count: usize) -> Vec<T> {
    self.consume_head_subscription();
    let mut out = DropOneByOne(Vec::with_capacity(count));
    for _ in 0..count {
      let end = match self.expect_event() {
        | SubscriberEvent::OnNext(elem) => {
          out.push(elem);
          continue;
        },
        | end => UserValue::new(end),
      };
      match &*end {
        | SubscriberEvent::OnComplete => panic!("expected {count} elements, got OnComplete after {}", out.len()),
        | SubscriberEvent::OnError(err) => panic!("expected {count} elements, got OnError({err})"),
        | _ => panic!("unexpected OnSubscribe while reading elements"),
      }
    }
    out.into_inner()
  }

  /// Asserts that the next events are `OnNext` of each element of `all`, in order
  /// (`TestSubscriber.ManualProbe#expectNextN(all)`).
  ///
  /// It pulls one element at a time, and none behind the one that fails. The iterator then drops the rest in
  /// one go, which aborts the process if the drops of two elements panic. A test that has such elements hands
  /// them over in a [`DropOneByOne`].
  ///
  /// # Panics
  ///
  /// Panics if an event does not arrive before the default timeout or does not equal the next
  /// expected `OnNext`.
  pub fn expect_next_n_elements(&self, all: impl IntoIterator<Item = T>) -> &Self {
    let mut all = DropOneByOne(Some(all.into_iter()));
    while let Some(expected) = all.as_mut().and_then(Iterator::next) {
      self.expect_next(expected);
    }
    self
  }

  /// Asserts the next event is either `OnNext(expected)` or `OnError(expected_error)`.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout, an `OnNext` element does not equal
  /// `expected`, an `OnError` does not match `expected_error`, or `OnComplete` / `OnSubscribe` is
  /// received.
  pub fn expect_next_or_error(&self, expected: T, expected_error: &StreamError) -> &Self {
    let expected = UserValue::new(expected);
    self.consume_head_subscription();
    match &*UserValue::new(self.expect_event()) {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(*actual, *expected, "expected OnNext({:?}), got OnNext({actual:?})", *expected);
        self
      },
      | SubscriberEvent::OnError(actual) => {
        assert!(actual.same_instance(expected_error), "expected OnError({expected_error}), got OnError({actual})");
        self
      },
      | SubscriberEvent::OnComplete => panic!("expected OnNext or OnError, got OnComplete"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext or OnError, got OnSubscribe"),
    }
  }

  /// Asserts the next event is either `OnNext(expected)` or `OnComplete`.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout, an `OnNext` element does not equal
  /// `expected`, or `OnError` / `OnSubscribe` is received.
  pub fn expect_next_or_complete(&self, expected: T) -> &Self {
    let expected = UserValue::new(expected);
    self.consume_head_subscription();
    match &*UserValue::new(self.expect_event()) {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(*actual, *expected, "expected OnNext({:?}), got OnNext({actual:?})", *expected);
        self
      },
      | SubscriberEvent::OnComplete => self,
      | SubscriberEvent::OnError(err) => panic!("expected OnNext or OnComplete, got OnError({err})"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext or OnComplete, got OnSubscribe"),
    }
  }
}

impl<T: Send + 'static> Subscriber<T> for TestSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnSubscribe(subscription));
    self.notify.notify_all();
    Ok(())
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnNext(element));
    self.notify.notify_all();
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnError(error));
    self.notify.notify_all();
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnComplete);
    self.notify.notify_all();
    Ok(())
  }
}
