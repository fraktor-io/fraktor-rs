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

//! `TestSubscriber` manual and convenience probes (`StreamTestKit.scala:404-760`).

use std::{
  collections::VecDeque,
  fmt,
  sync::{Condvar, Mutex},
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  error::StreamError,
  sync::Arc,
};

use super::SubscriberEvent;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

struct ProbeState<T> {
  events: VecDeque<SubscriberEvent<T>>,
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
      state: Mutex::new(ProbeState { events: VecDeque::new(), subscription: None }),
      notify: Condvar::new(),
    })
  }

  /// Creates a convenience probe (`TestSubscriber.probe`).
  #[must_use]
  pub fn probe() -> Arc<Self> {
    Self::manual_probe()
  }

  /// Pops and returns the next raw [`SubscriberEvent`], waiting up to `timeout`.
  ///
  /// # Panics
  ///
  /// Panics if no [`SubscriberEvent`] arrives within `timeout`.
  pub fn expect_event_within(&self, timeout: Duration) -> SubscriberEvent<T> {
    let deadline = Instant::now() + timeout;
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    loop {
      if let Some(event) = guard.events.pop_front() {
        return event;
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      assert!(!remaining.is_zero(), "timeout ({timeout:?}) while expecting SubscriberEvent");
      let (next_guard, _) = self.notify.wait_timeout(guard, remaining).unwrap_or_else(|e| e.into_inner());
      guard = next_guard;
    }
  }

  /// Pops and returns the next raw [`SubscriberEvent`], waiting up to `DEFAULT_TIMEOUT`.
  pub fn expect_event(&self) -> SubscriberEvent<T> {
    self.expect_event_within(DEFAULT_TIMEOUT)
  }

  /// Expects `OnSubscribe`, stores the subscription on the probe, and returns it.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or the next event is not
  /// `SubscriberEvent::OnSubscribe`.
  pub fn expect_subscription(&self) -> Arc<dyn Subscription> {
    let event = self.expect_event();
    let SubscriberEvent::OnSubscribe(sub) = event else {
      panic!("expected OnSubscribe event");
    };
    let prev = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscription.replace(sub.clone())
    };
    drop(prev);
    sub
  }

  /// Ensures a subscription was obtained (waiting for `OnSubscribe` if needed) and calls `request(n)`.
  pub fn request(&self, n: i64) -> &Self {
    let sub = self.ensure_subscription();
    sub.request(n);
    self
  }

  /// Ensures a subscription was obtained and calls `cancel()`.
  pub fn cancel(&self) -> &Self {
    let sub = self.ensure_subscription();
    sub.cancel();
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
    match self.expect_event() {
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
    match self.expect_event() {
      | SubscriberEvent::OnError(err) => err,
      | SubscriberEvent::OnNext(_) => panic!("expected OnError, got OnNext"),
      | SubscriberEvent::OnComplete => panic!("expected OnError, got OnComplete"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnError, got OnSubscribe"),
    }
  }

  /// Asserts that the next event is `OnNext` matching `pf`, returning its mapped value.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout, the next event is not
  /// `SubscriberEvent::OnNext`, or `pf` returns `None`.
  pub fn expect_next_pf<R>(&self, pf: impl FnOnce(&T) -> Option<R>) -> R {
    self.expect_next_with_timeout_pf(DEFAULT_TIMEOUT, pf)
  }

  /// Asserts that the next event arrives within `timeout` and is `OnNext` matching `pf`,
  /// returning its mapped value (`TestSubscriber.Probe#expectNextWithTimeoutPF`).
  ///
  /// # Panics
  ///
  /// Panics with a message containing `timeout` if no event arrives within `timeout`, or if the
  /// next event is not `SubscriberEvent::OnNext` or `pf` returns `None`.
  pub fn expect_next_with_timeout_pf<R>(&self, timeout: Duration, pf: impl FnOnce(&T) -> Option<R>) -> R {
    self.consume_head_subscription();
    match self.expect_event_within(timeout) {
      | SubscriberEvent::OnNext(elem) => {
        pf(&elem).unwrap_or_else(|| panic!("expected message matching partial function"))
      },
      | SubscriberEvent::OnComplete => panic!("expected OnNext, got OnComplete"),
      | SubscriberEvent::OnError(err) => panic!("expected OnNext, got OnError({err})"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext, got OnSubscribe"),
    }
  }

  /// Asserts that the next event is `OnNext` matching `pf` and returns the probe for chaining
  /// (`TestSubscriber.Probe#expectNextChainingPF`).
  ///
  /// # Panics
  ///
  /// Panics under the same conditions as [`Self::expect_next_pf`].
  pub fn expect_next_chaining_pf<R>(&self, pf: impl FnOnce(&T) -> Option<R>) -> &Self {
    self.expect_next_chaining_pf_within(DEFAULT_TIMEOUT, pf)
  }

  /// Asserts that the next event arrives within `timeout` and is `OnNext` matching `pf`, and
  /// returns the probe for chaining (`TestSubscriber.Probe#expectNextChainingPF(max, f)`).
  ///
  /// # Panics
  ///
  /// Panics under the same conditions as [`Self::expect_next_with_timeout_pf`].
  pub fn expect_next_chaining_pf_within<R>(&self, timeout: Duration, pf: impl FnOnce(&T) -> Option<R>) -> &Self {
    self.expect_next_with_timeout_pf(timeout, pf);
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

  /// Requests all elements until completion (`TestSubscriber.Probe#toStrict`, `StreamTestKitSpec.scala:32-71`).
  ///
  /// # Panics
  ///
  /// Panics if waiting for a subscription or event times out, or if `SubscriberEvent::OnError` is
  /// received before completion.
  pub fn to_strict(&self) -> Vec<T>
  where
    T: fmt::Debug,
  {
    let sub = self.ensure_subscription();
    sub.request(i64::MAX);
    let mut collected = Vec::new();
    loop {
      match self.expect_event() {
        | SubscriberEvent::OnNext(elem) => collected.push(elem),
        | SubscriberEvent::OnComplete => return collected,
        | SubscriberEvent::OnError(err) => {
          panic!("toStrict received OnError({err}) after collecting {collected:?}");
        },
        | SubscriberEvent::OnSubscribe(_) => {},
      }
    }
  }

  fn ensure_subscription(&self) -> Arc<dyn Subscription> {
    let existing = {
      let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscription.clone()
    };
    if let Some(sub) = existing {
      return sub;
    }
    self.expect_subscription()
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
    self.consume_head_subscription();
    match self.expect_event() {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(actual, expected, "expected OnNext({expected:?}), got OnNext({actual:?})");
        self
      },
      | SubscriberEvent::OnComplete => panic!("expected OnNext({expected:?}), got OnComplete"),
      | SubscriberEvent::OnError(err) => panic!("expected OnNext({expected:?}), got OnError({err})"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext({expected:?}), got OnSubscribe"),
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
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
      match self.expect_event() {
        | SubscriberEvent::OnNext(elem) => out.push(elem),
        | SubscriberEvent::OnComplete => panic!("expected {count} elements, got OnComplete after {}", out.len()),
        | SubscriberEvent::OnError(err) => panic!("expected {count} elements, got OnError({err})"),
        | SubscriberEvent::OnSubscribe(_) => panic!("unexpected OnSubscribe while reading elements"),
      }
    }
    out
  }

  /// Asserts that the next events are `OnNext` of `elements`, in order
  /// (`TestSubscriber.Probe#expectNextN(all)`).
  ///
  /// # Panics
  ///
  /// Panics at the first event that is not `OnNext` of the corresponding element, or if waiting
  /// for an event times out.
  pub fn expect_next_elements(&self, elements: impl IntoIterator<Item = T>) -> &Self {
    for expected in elements {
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
    self.consume_head_subscription();
    match self.expect_event() {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(actual, expected, "expected OnNext({expected:?}), got OnNext({actual:?})");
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
    self.consume_head_subscription();
    match self.expect_event() {
      | SubscriberEvent::OnNext(actual) => {
        assert_eq!(actual, expected, "expected OnNext({expected:?}), got OnNext({actual:?})");
        self
      },
      | SubscriberEvent::OnComplete => self,
      | SubscriberEvent::OnError(err) => panic!("expected OnNext or OnComplete, got OnError({err})"),
      | SubscriberEvent::OnSubscribe(_) => panic!("expected OnNext or OnComplete, got OnSubscribe"),
    }
  }
}

impl<T: Send + 'static> Subscriber<T> for TestSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnSubscribe(subscription));
    self.notify.notify_all();
  }

  fn on_next(&self, element: T) {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnNext(element));
    self.notify.notify_all();
  }

  fn on_error(&self, error: StreamError) {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnError(error));
    self.notify.notify_all();
  }

  fn on_complete(&self) {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.push_back(SubscriberEvent::OnComplete);
    self.notify.notify_all();
  }
}
