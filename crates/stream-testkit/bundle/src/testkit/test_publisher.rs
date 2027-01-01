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

//! `TestPublisher` manual and convenience probes (`StreamTestKit.scala:91-390`).

use std::{
  collections::VecDeque,
  iter,
  sync::{Condvar, Mutex},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  error::StreamError,
  sync::{Arc, Weak},
};

use super::{time_factor::dilated, PublisherEvent};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

struct TestPublisherState<T> {
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  events: VecDeque<PublisherEvent>,
  /// Whether the probe has its subscription (`StreamTestKit.scala:314`).
  subscribed: bool,
  pending_request: i64,
}

struct ProbeSubscription<T> {
  publisher: Weak<TestPublisher<T>>,
}

impl<T: Send + 'static> Subscription for ProbeSubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    if let Some(pub_ref) = self.publisher.upgrade() {
      let mut guard = pub_ref.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.events.push_back(PublisherEvent::RequestMore(n));
      pub_ref.notify.notify_all();
    }
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    if let Some(pub_ref) = self.publisher.upgrade() {
      let mut guard = pub_ref.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.events.push_back(PublisherEvent::CancelSubscription);
      pub_ref.notify.notify_all();
    }
    Ok(())
  }
}

/// Probe implementing [`Publisher`] for driving test streams (`StreamTestKit.scala`).
pub struct TestPublisher<T> {
  auto_request: bool,
  self_ref: Mutex<Option<Weak<Self>>>,
  state: Mutex<TestPublisherState<T>>,
  notify: Condvar,
}

impl<T: Send + 'static> TestPublisher<T> {
  fn build(auto_request: bool) -> Arc<Self> {
    let probe = Arc::new(Self {
      auto_request,
      self_ref: Mutex::new(None),
      state: Mutex::new(TestPublisherState {
        subscriber: None,
        events: VecDeque::new(),
        subscribed: false,
        pending_request: 0,
      }),
      notify: Condvar::new(),
    });
    let weak = Arc::downgrade(&probe);
    *probe.self_ref.lock().unwrap_or_else(|e| e.into_inner()) = Some(weak);
    probe
  }

  /// Creates a manual probe (`TestPublisher.manualProbe`) that sends without auto-acquiring demand.
  #[must_use]
  pub fn manual_probe() -> Arc<Self> {
    Self::build(false)
  }

  /// Creates a convenience probe (`TestPublisher.probe`) that acquires demand before `send_next`.
  #[must_use]
  pub fn probe() -> Arc<Self> {
    Self::build(true)
  }

  /// Expects a `Subscribe` event, which gives the probe its subscription.
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or the next event is not
  /// `PublisherEvent::Subscribe`.
  pub fn expect_subscription(&self) {
    match self.expect_event() {
      | PublisherEvent::Subscribe => self.state.lock().unwrap_or_else(|e| e.into_inner()).subscribed = true,
      | other => panic!("expected Subscribe, got {other:?}"),
    }
  }

  /// Pops the next [`PublisherEvent`], waiting up to the default timeout of 3 seconds, which
  /// `FRAKTOR_TEST_TIME_FACTOR` dilates (`TestKit.scala:252`).
  ///
  /// # Panics
  ///
  /// Panics if no [`PublisherEvent`] arrives before the default timeout.
  pub fn expect_event(&self) -> PublisherEvent {
    let timeout = dilated(DEFAULT_TIMEOUT);
    self
      .poll_event(timeout)
      .unwrap_or_else(|| panic!("timeout ({timeout:?}) during expectMsg while waiting for PublisherEvent"))
  }

  /// Pops events in order until the queue is empty and the dilated `max` is over (`receiveWhile(max)` with
  /// a function that is defined for every event, `StreamTestKit.scala:207-211`).
  ///
  /// `max` bounds the wait on an empty queue, not the whole call. Events that are already queued are taken
  /// even when no time is left, so `Duration::ZERO` drains the queue, and the call goes on for as long as a
  /// producer keeps the queue nonempty (`TestKit.scala:786-815`, `TestKit.scala:844-849`). Pekko has
  /// `receiveWithin` on the subscriber probe only, and it ends in the same way (`StreamTestKit.scala:897-903`).
  pub fn receive_within(&self, max: Duration) -> Vec<PublisherEvent> {
    let deadline = Instant::now() + dilated(max);
    iter::from_fn(|| self.poll_event(deadline.saturating_duration_since(Instant::now()))).collect()
  }

  fn poll_event(&self, timeout: Duration) -> Option<PublisherEvent> {
    let deadline = Instant::now() + timeout;
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    loop {
      if let Some(event) = guard.events.pop_front() {
        // The test of a manual probe holds the subscription of each `Subscribe` that it takes.
        guard.subscribed |= !self.auto_request && event == PublisherEvent::Subscribe;
        return Some(event);
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
        return None;
      }
      let (next_guard, _) = self.notify.wait_timeout(guard, remaining).unwrap_or_else(|e| e.into_inner());
      guard = next_guard;
    }
  }

  /// Expects a [`PublisherEvent`] matching `pf`, panicking if `pf` returns `None`. The event is
  /// consumed in both cases (`TestKit.scala:485-491`).
  ///
  /// # Panics
  ///
  /// Panics if no event arrives before the default timeout or `pf` returns `None` for the next
  /// event.
  pub fn expect_event_pf<R>(&self, pf: impl FnOnce(&PublisherEvent) -> Option<R>) -> R {
    let event = self.expect_event();
    pf(&event).unwrap_or_else(|| panic!("expected PublisherEvent matching partial function, got {event:?}"))
  }

  /// Expects `RequestMore(n)` and adds `n` to `pending_request` (`StreamTestKit.scala:346-350`).
  ///
  /// A probe that does not have its subscription yet expects `Subscribe` first, so a convenience
  /// probe whose `Subscribe` was taken by [`Self::expect_event`] or [`Self::expect_event_pf`] fails.
  ///
  /// # Panics
  ///
  /// Panics if an event does not arrive before the default timeout, if the probe has no
  /// subscription and the next event is not `PublisherEvent::Subscribe`, or if the event after that
  /// is not `PublisherEvent::RequestMore`.
  pub fn expect_request(&self) -> i64 {
    if !self.state.lock().unwrap_or_else(|e| e.into_inner()).subscribed {
      self.expect_subscription();
    }
    match self.expect_event() {
      | PublisherEvent::RequestMore(n) => {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.pending_request = guard.pending_request.saturating_add(n);
        n
      },
      | other => panic!("expected RequestMore, got {other:?}"),
    }
  }

  /// Returns current `pending_request`.
  #[must_use]
  pub fn pending_request(&self) -> i64 {
    self.state.lock().unwrap_or_else(|e| e.into_inner()).pending_request
  }

  /// Sends `element` to the attached subscriber.
  ///
  /// For convenience probes (`probe()`), if `pending_request == 0`, waits for `RequestMore` first
  /// (matching Pekko `TestPublisher.Probe.sendNext`). Manual probes (`manual_probe()`) send directly.
  ///
  /// # Panics
  ///
  /// Panics if no subscriber is attached to this probe, or (for convenience probes with zero
  /// pending demand) if waiting for `PublisherEvent::RequestMore` fails.
  pub fn send_next(&self, element: T) {
    let element = UserValue::new(element);
    if self.auto_request && self.pending_request() == 0 {
      self.expect_request();
    }
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      if guard.pending_request > 0 {
        guard.pending_request -= 1;
      }
      guard.subscriber.clone().expect("no subscriber attached to TestPublisher")
    };
    sub.on_next(element.into_inner()).expect("on_next");
  }

  /// Sends `on_complete` to the attached subscriber.
  ///
  /// # Panics
  ///
  /// Panics if no subscriber is attached to this probe.
  pub fn send_complete(&self) {
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscriber.take().expect("no subscriber attached to TestPublisher")
    };
    sub.on_complete().expect("on_complete");
  }

  /// Sends `on_error` to the attached subscriber.
  ///
  /// # Panics
  ///
  /// Panics if no subscriber is attached to this probe.
  pub fn send_error(&self, error: StreamError) {
    let error = UserValue::new(error);
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscriber.take().expect("no subscriber attached to TestPublisher")
    };
    sub.on_error(error.into_inner()).expect("on_error");
  }
}

impl<T: Send + 'static> Publisher<T> for TestPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let prev_subscriber = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      let prev = guard.subscriber.replace(subscriber.clone());
      guard.events.push_back(PublisherEvent::Subscribe);
      self.notify.notify_all();
      prev
    };
    drop(prev_subscriber);
    let weak = self.self_ref.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some(publisher) = weak {
      let sub: Box<dyn Subscription> = Box::new(ProbeSubscription { publisher });
      subscriber.on_subscribe(Arc::from(sub))?;
    }
    Ok(())
  }
}
