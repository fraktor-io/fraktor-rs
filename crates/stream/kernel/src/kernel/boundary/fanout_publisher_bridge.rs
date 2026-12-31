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

//! Multi-subscriber fanout publisher bridge (`FanoutPublisherBridgeStage.scala:45-246`).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  vec::Vec,
};

use fraktor_stream_domain::boundary::BoundaryDemand;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  attributes::SubscriptionTimeoutMode,
  buffer::{ResizableMultiReaderRingBuffer, RingCursor},
  error::{OneByOne, SpecViolationError, StreamError, SubscriptionTimeoutError},
  materializer::RetentionHandle,
  sync::{Arc, LockCell, Weak},
};

use core::mem;
type UpstreamCancelHook = Box<dyn FnOnce() + Send>;
type PendingErrorStep<T> = (FanoutDelivery<T>, Vec<Arc<T>>, Option<UpstreamCancelHook>);
type DeliveryStep<T> = (Option<FanoutDelivery<T>>, Vec<Arc<T>>, Option<UpstreamCancelHook>);

struct FanoutSubEntry<T> {
  subscriber: Arc<dyn Subscriber<T>>,
  cursor: u64,
  demand: BoundaryDemand,
  subscribing: bool,
  pending_error: Option<StreamError>,
}

/// A subscription is the cursor of its subscriber (`SubscriptionWithCursor`, `SubscriberManagement.scala:49-61`).
impl<T> RingCursor for FanoutSubEntry<T> {
  fn cursor(&self) -> u64 {
    self.cursor
  }

  fn set_cursor(&mut self, index: u64) {
    self.cursor = index;
  }
}

enum FanoutUpstreamState {
  Active,
  Completed,
  Failed,
}

struct FanoutBridgeState<T> {
  ring: ResizableMultiReaderRingBuffer<Arc<T>>,
  next_sub_id: u64,
  subscribers: BTreeMap<u64, FanoutSubEntry<T>>,
  ready_queue: VecDeque<u64>,
  ready_set: BTreeSet<u64>,
  pending_error_queue: VecDeque<u64>,
  ever_subscribed: bool,
  upstream_state: FanoutUpstreamState,
  stage_completed: bool,
  stage_failed: Option<StreamError>,
  timeout_mode: SubscriptionTimeoutMode,
  timeout_millis: u64,
  timeout_fired: bool,
  warn_count: u32,
  draining: bool,
  upstream_cancel_requested: bool,
  on_upstream_cancel: Option<UpstreamCancelHook>,
}

impl<T> FanoutBridgeState<T> {
  fn enqueue_ready(&mut self, sub_id: u64) {
    if self.ready_set.insert(sub_id) {
      self.ready_queue.push_back(sub_id);
    }
  }

  fn enqueue_all_ready(&mut self) {
    let ids: Vec<u64> = self.subscribers.keys().copied().collect();
    for id in ids {
      self.enqueue_ready(id);
    }
  }

  fn complete_on_last_subscriber_exit(&mut self) -> Option<UpstreamCancelHook> {
    if self.subscribers.is_empty()
      && self.ever_subscribed
      && self.stage_failed.is_none()
      && !matches!(self.upstream_state, FanoutUpstreamState::Failed)
    {
      self.stage_completed = true;
      self.upstream_state = FanoutUpstreamState::Completed;
      self.upstream_cancel_requested = true;
      return self.on_upstream_cancel.take();
    }
    None
  }
}

impl<T> Drop for FanoutBridgeState<T> {
  /// Nobody ended the bridge, so its subscribers and elements are still here.
  fn drop(&mut self) {
    let mut subscribers = mem::take(&mut self.subscribers);
    OneByOne::release(self.ring.clear_reclaiming(&mut subscribers));
    OneByOne::release(subscribers.into_values());
  }
}

enum FanoutDelivery<T> {
  Next(u64, Arc<dyn Subscriber<T>>, Arc<T>),
  Complete(Arc<dyn Subscriber<T>>),
  Error(Arc<dyn Subscriber<T>>, StreamError),
}

struct FanoutSubscription<T: Clone + Send + Sync + 'static> {
  bridge: Weak<FanoutPublisherBridge<T>>,
  sub_id: u64,
}

impl<T: Clone + Send + Sync + 'static> Subscription for FanoutSubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    if let Some(bridge) = self.bridge.upgrade() {
      bridge.request_from(self.sub_id, n);
    }
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    if let Some(bridge) = self.bridge.upgrade() {
      bridge.cancel_sub(self.sub_id);
    }
    Ok(())
  }
}

/// Multi-subscriber fanout publisher backed by [`ResizableMultiReaderRingBuffer`].
///
/// Elements are stored as `Arc<T>` so user `T::clone()` and `T::drop()` run strictly outside
/// the internal [`LockCell`], and all subscriber notifications are dispatched in O(1)/O(log N)
/// per step through a single non-reentrant `drain` loop.
pub struct FanoutPublisherBridge<T: Clone + Send + Sync + 'static> {
  self_ref: LockCell<Option<Weak<Self>>>,
  retention: LockCell<Option<Arc<RetentionHandle>>>,
  state: LockCell<FanoutBridgeState<T>>,
}

impl<T: Clone + Send + Sync + 'static> FanoutPublisherBridge<T> {
  /// Creates a fanout publisher bridge with validated power-of-two ring buffer bounds
  /// and default 5000ms subscription timeout.
  ///
  /// # Errors
  /// Returns a stream error if the buffer sizes are invalid.
  pub fn new(
    initial_size: u32,
    max_size: u32,
    timeout_mode: SubscriptionTimeoutMode,
  ) -> Result<Arc<Self>, StreamError> {
    Self::with_timeout(initial_size, max_size, timeout_mode, 5_000)
  }

  /// Creates a fanout publisher bridge with explicit `timeout_millis`.
  ///
  /// # Errors
  /// Returns a stream error if the buffer sizes are invalid.
  pub fn with_timeout(
    initial_size: u32,
    max_size: u32,
    timeout_mode: SubscriptionTimeoutMode,
    timeout_millis: u64,
  ) -> Result<Arc<Self>, StreamError> {
    let ring = ResizableMultiReaderRingBuffer::new(initial_size, max_size)?;
    let bridge = Arc::new(Self {
      self_ref: LockCell::new(None),
      retention: LockCell::new(None),
      state: LockCell::new(FanoutBridgeState {
        ring,
        next_sub_id: 1,
        subscribers: BTreeMap::new(),
        ready_queue: VecDeque::new(),
        ready_set: BTreeSet::new(),
        pending_error_queue: VecDeque::new(),
        ever_subscribed: false,
        upstream_state: FanoutUpstreamState::Active,
        stage_completed: false,
        stage_failed: None,
        timeout_mode,
        timeout_millis,
        timeout_fired: false,
        warn_count: 0,
        draining: false,
        upstream_cancel_requested: false,
        on_upstream_cancel: None,
      }),
    });
    let weak = Arc::downgrade(&bridge);
    let prev = bridge.self_ref.with(|slot| slot.replace(weak));
    drop(prev);
    Ok(bridge)
  }

  /// Attaches the materializer retention released automatically when this bridge terminates.
  pub(crate) fn set_retention(&self, retention: Arc<RetentionHandle>) {
    let prev = self.retention.with(|slot| slot.replace(retention));
    drop(prev);
    let already_terminal =
      self.state.with(|st| st.stage_completed || (st.stage_failed.is_some() && st.subscribers.is_empty()));
    if already_terminal {
      self.release_retention();
    }
  }

  fn release_retention(&self) {
    if let Some(retention) = self.retention.with(Option::take) {
      retention.release();
    }
  }

  /// Registers a callback invoked outside locks when the last subscriber cancels or fails
  /// downstream, or when a Cancel-mode timeout or materializer abort cancels upstream.
  pub fn set_upstream_cancel_hook(&self, hook: impl FnOnce() + Send + 'static) {
    self.store_upstream_cancel_hook(Box::new(hook));
  }

  fn store_upstream_cancel_hook(&self, hook: UpstreamCancelHook) {
    let mut slot = Some(hook);
    let already_cancelled = self.state.with(|st| {
      if st.upstream_cancel_requested {
        true
      } else {
        mem::swap(&mut st.on_upstream_cancel, &mut slot);
        false
      }
    });
    if already_cancelled {
      if let Some(h) = slot.take() {
        StreamError::run_cleanup(h);
      }
    } else {
      drop(slot);
    }
  }

  /// Returns the configured subscription timeout duration in milliseconds.
  #[must_use]
  pub fn timeout_millis(&self) -> u64 {
    self.state.with(|st| st.timeout_millis)
  }

  /// Evaluates elapsed time against `timeout_millis` and triggers timeout handling at most once.
  pub fn check_timeout(&self, elapsed_millis: u64) {
    let should_fire = self.state.with(|st| !st.timeout_fired && elapsed_millis >= st.timeout_millis);
    if should_fire {
      self.on_subscription_timeout();
    }
  }

  /// Attempts to push an upstream element into the shared ring buffer, returning `Err(elem)`
  /// without dropping it if the buffer is full or the stage has terminated.
  ///
  /// # Errors
  /// Returns the unconsumed element when the ring is full or the stage has ended.
  pub fn try_push_upstream(&self, elem: T) -> Result<(), T> {
    let mut pending = Some(Arc::new(elem));
    let (accepted, rejected) = self.state.with(|st| {
      if st.stage_completed || st.stage_failed.is_some() || !matches!(st.upstream_state, FanoutUpstreamState::Active) {
        return (false, pending.take());
      }
      if let Some(val) = pending.take() {
        return match st.ring.try_write(val, &mut st.subscribers) {
          | Ok(()) => {
            st.enqueue_all_ready();
            (true, None)
          },
          | Err(returned) => (false, Some(returned)),
        };
      }
      (false, None)
    });
    drop(pending);
    if accepted {
      self.drain();
      return Ok(());
    }
    match rejected {
      | Some(arc) => match Arc::try_unwrap(arc) {
        | Ok(val) => Err(val),
        | Err(shared) => Err((*shared).clone()),
      },
      | None => Ok(()),
    }
  }

  /// Pushes an upstream element into the shared ring buffer. Returns `false` if full at `max_size`.
  pub fn push_upstream(&self, elem: T) -> bool {
    self.try_push_upstream(elem).is_ok()
  }

  /// Signals upstream completion; active subscribers drain remaining buffered items before
  /// completing.
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if !st.stage_completed && matches!(st.upstream_state, FanoutUpstreamState::Active) {
        st.upstream_state = FanoutUpstreamState::Completed;
        if st.subscribers.is_empty() && st.ring.is_empty() {
          st.stage_completed = true;
        } else {
          st.enqueue_all_ready();
        }
      }
    });
    self.drain();
  }

  /// Signals upstream failure; ignored once the stage has already completed normally.
  pub fn fail_upstream(&self, error: StreamError) {
    let mut err_opt = Some(error);
    let (reclaimed, cancel_hook) = self.state.with(|st| {
      if !st.stage_completed && st.stage_failed.is_none() && matches!(st.upstream_state, FanoutUpstreamState::Active) {
        if let Some(err) = err_opt.take() {
          st.upstream_state = FanoutUpstreamState::Failed;
          st.stage_failed = Some(err);
          st.enqueue_all_ready();
          let reclaimed = st.ring.clear_reclaiming(&mut st.subscribers);
          let hook = st.on_upstream_cancel.take();
          return (reclaimed, hook);
        }
      }
      (Vec::new(), None)
    });
    StreamError::run_cleanup(move || err_opt);
    OneByOne::release(reclaimed);
    StreamError::run_cleanup(move || cancel_hook);
    self.drain();
  }

  /// Abruptly terminates this bridge on materializer shutdown, invoking any registered upstream
  /// cancel hook strictly outside locks and failing all active and late subscribers.
  pub fn abort(&self, error: StreamError) {
    let mut err_opt = Some(error);
    let (reclaimed, cancel_hook) = self.state.with(|st| {
      if !st.stage_completed && st.stage_failed.is_none() {
        if let Some(err) = err_opt.take() {
          st.upstream_state = FanoutUpstreamState::Failed;
          st.stage_failed = Some(err);
          st.upstream_cancel_requested = true;
          st.enqueue_all_ready();
          let reclaimed = st.ring.clear_reclaiming(&mut st.subscribers);
          let hook = st.on_upstream_cancel.take();
          return (reclaimed, hook);
        }
      }
      (Vec::new(), None)
    });
    StreamError::run_cleanup(move || err_opt);
    OneByOne::release(reclaimed);
    if let Some(h) = cancel_hook {
      StreamError::run_cleanup(h);
    }
    self.drain();
  }

  /// Fires the subscription timeout timer at most once (`FanoutPublisherBridgeStage.scala:97-113`).
  pub fn on_subscription_timeout(&self) {
    let (reclaimed, cancel_hook) = self.state.with(|st| {
      if st.timeout_fired || st.ever_subscribed || st.stage_completed || st.stage_failed.is_some() {
        return (Vec::new(), None);
      }
      st.timeout_fired = true;
      match st.timeout_mode {
        | SubscriptionTimeoutMode::Cancel => {
          let err = StreamError::from_error(SubscriptionTimeoutError::new(
            "FanoutPublisherBridgeStage subscription timeout expired",
          ));
          st.upstream_state = FanoutUpstreamState::Failed;
          st.stage_failed = Some(err);
          st.upstream_cancel_requested = true;
          let reclaimed = st.ring.clear_reclaiming(&mut st.subscribers);
          let hook = st.on_upstream_cancel.take();
          (reclaimed, hook)
        },
        | SubscriptionTimeoutMode::Warn => {
          st.warn_count = st.warn_count.saturating_add(1);
          (Vec::new(), None)
        },
        | SubscriptionTimeoutMode::Noop => (Vec::new(), None),
      }
    });
    OneByOne::release(reclaimed);
    if let Some(h) = cancel_hook {
      StreamError::run_cleanup(h);
    }
    self.drain();
  }

  /// Returns the number of currently active subscribers.
  #[must_use]
  pub fn subscriber_count(&self) -> usize {
    self.state.with(|st| st.subscribers.len())
  }

  /// Returns `true` if the stage has completed normally.
  #[must_use]
  pub fn is_stage_completed(&self) -> bool {
    self.state.with(|st| st.stage_completed)
  }

  /// Returns `true` if the stage has failed.
  #[must_use]
  pub fn is_stage_failed(&self) -> bool {
    self.state.with(|st| st.stage_failed.is_some())
  }

  /// Returns how many subscription-timeout warnings have been emitted (`Warn` mode).
  #[must_use]
  pub fn warn_count(&self) -> u32 {
    self.state.with(|st| st.warn_count)
  }

  /// Returns the current number of buffered elements in the ring buffer.
  #[must_use]
  pub fn buffered_len(&self) -> usize {
    self.state.with(|st| st.ring.len())
  }

  fn request_from(&self, sub_id: u64, n: i64) {
    self.state.with(|st| {
      let Some(entry) = st.subscribers.get_mut(&sub_id) else {
        return;
      };
      if entry.pending_error.is_some() {
        return;
      }
      match entry.demand.add_saturating(n) {
        | Ok(next) => {
          entry.demand = next;
          st.enqueue_ready(sub_id);
        },
        | Err(_) => {
          entry.pending_error = Some(StreamError::from_error(SpecViolationError::non_positive_request()));
          st.pending_error_queue.push_back(sub_id);
        },
      }
    });
    self.drain();
  }

  fn cancel_sub(&self, sub_id: u64) {
    let (dropped_sub, reclaimed, cancel_hook) = self.state.with(|st| {
      st.ready_set.remove(&sub_id);
      let removed = st.subscribers.remove(&sub_id);
      if let Some(entry) = removed {
        let reclaimed = st.ring.remove_cursor_reclaiming(&entry, &mut st.subscribers);
        let hook = st.complete_on_last_subscriber_exit();
        (Some(entry.subscriber), reclaimed, hook)
      } else {
        (None, Vec::new(), None)
      }
    });
    StreamError::run_cleanup(move || dropped_sub);
    OneByOne::release(reclaimed);
    if let Some(h) = cancel_hook {
      StreamError::run_cleanup(h);
    }
    let terminal = self.state.with(|st| st.stage_completed || (st.stage_failed.is_some() && st.subscribers.is_empty()));
    if terminal {
      self.release_retention();
    }
  }

  fn drain(&self) {
    let acquired = self.state.with(|st| {
      if st.draining {
        return false;
      }
      st.draining = true;
      true
    });
    if !acquired {
      return;
    }

    loop {
      let (delivery, reclaimed, cancel_hook) = self.next_delivery_step();
      OneByOne::release(reclaimed);
      if let Some(h) = cancel_hook {
        StreamError::run_cleanup(h);
      }
      let Some(item) = delivery else {
        break;
      };
      let subscriber = match item {
        | FanoutDelivery::Next(id, sub, elem_arc) => {
          if let Err(error) = StreamError::catching(|| sub.on_next((*elem_arc).clone())).flatten() {
            StreamError::run_cleanup(move || error);
            self.cancel_sub(id);
          }
          StreamError::run_cleanup(move || elem_arc);
          sub
        },
        | FanoutDelivery::Complete(sub) => {
          StreamError::run_cleanup(|| sub.on_complete());
          sub
        },
        | FanoutDelivery::Error(sub, err) => {
          StreamError::run_cleanup(|| sub.on_error(err));
          sub
        },
      };
      // The other subscribers still wait for theirs.
      StreamError::run_cleanup(move || subscriber);
    }
    let terminal = self.state.with(|st| st.stage_completed || (st.stage_failed.is_some() && st.subscribers.is_empty()));
    if terminal {
      self.release_retention();
    }
  }

  fn pop_pending_error_step(st: &mut FanoutBridgeState<T>) -> Option<PendingErrorStep<T>> {
    let mut deferred = Vec::new();
    while let Some(id) = st.pending_error_queue.pop_front() {
      let Some(entry) = st.subscribers.get(&id) else {
        continue;
      };
      if entry.subscribing {
        deferred.push(id);
        continue;
      }
      if entry.pending_error.is_none() {
        continue;
      }
      for d in deferred.drain(..) {
        st.pending_error_queue.push_back(d);
      }
      st.ready_set.remove(&id);
      if let Some(mut entry) = st.subscribers.remove(&id) {
        let reclaimed = st.ring.remove_cursor_reclaiming(&entry, &mut st.subscribers);
        let hook = st.complete_on_last_subscriber_exit();
        if let Some(err) = entry.pending_error.take() {
          return Some((FanoutDelivery::Error(entry.subscriber, err), reclaimed, hook));
        }
      }
    }
    for d in deferred {
      st.pending_error_queue.push_back(d);
    }
    None
  }

  fn pop_stage_failed_step(
    st: &mut FanoutBridgeState<T>,
    err: StreamError,
  ) -> Option<(FanoutDelivery<T>, Vec<Arc<T>>)> {
    let mut deferred = Vec::new();
    while let Some(id) = st.ready_queue.pop_front() {
      st.ready_set.remove(&id);
      let Some(entry) = st.subscribers.get(&id) else {
        continue;
      };
      if entry.subscribing {
        deferred.push(id);
        continue;
      }
      for d in deferred.drain(..) {
        st.enqueue_ready(d);
      }
      if let Some(entry) = st.subscribers.remove(&id) {
        let reclaimed = st.ring.remove_cursor_reclaiming(&entry, &mut st.subscribers);
        return Some((FanoutDelivery::Error(entry.subscriber, err), reclaimed));
      }
    }
    for d in deferred {
      st.enqueue_ready(d);
    }
    None
  }

  fn ready_subscriber_step(st: &mut FanoutBridgeState<T>, id: u64) -> Option<(FanoutDelivery<T>, Vec<Arc<T>>)> {
    let entry = st.subscribers.get_mut(&id)?;
    if entry.subscribing {
      return None;
    }
    let completed = matches!(st.upstream_state, FanoutUpstreamState::Completed);
    if st.ring.remaining_for(entry) == 0 {
      if !completed {
        return None;
      }
      let entry = st.subscribers.remove(&id)?;
      let reclaimed = st.ring.remove_cursor_reclaiming(&entry, &mut st.subscribers);
      if st.subscribers.is_empty() && st.ring.is_empty() {
        st.stage_completed = true;
      }
      return Some((FanoutDelivery::Complete(entry.subscriber), reclaimed));
    }

    let next_demand = entry.demand.consume_one()?;
    let (elem, reclaimed) = st.ring.read_reclaiming(id, &mut st.subscribers).ok()?;
    let entry = st.subscribers.get_mut(&id)?;
    entry.demand = next_demand;
    let sub = entry.subscriber.clone();
    let caught_up = st.ring.remaining_for(entry) == 0;
    let requeue = if caught_up { completed } else { entry.demand.remaining() > 0 };
    if requeue {
      st.enqueue_ready(id);
    }
    Some((FanoutDelivery::Next(id, sub, elem), reclaimed))
  }

  fn next_delivery_step(&self) -> DeliveryStep<T> {
    self.state.with(|st| {
      // 1. Subscriber-specific pending errors (e.g. SpecViolationError from request(<=0)) take precedence.
      if let Some((delivery, reclaimed, hook)) = Self::pop_pending_error_step(st) {
        return (Some(delivery), reclaimed, hook);
      }

      // 2. Stage-wide failure propagates to all non-subscribing active subscribers.
      if let Some(err) = st.stage_failed.clone() {
        if let Some((delivery, reclaimed)) = Self::pop_stage_failed_step(st, err) {
          return (Some(delivery), reclaimed, None);
        }
        st.draining = false;
        return (None, Vec::new(), None);
      }

      // 3. O(1) pop from ready_queue for demand-driven Next or terminal Complete.
      while let Some(id) = st.ready_queue.pop_front() {
        st.ready_set.remove(&id);
        if let Some((delivery, reclaimed)) = Self::ready_subscriber_step(st, id) {
          return (Some(delivery), reclaimed, None);
        }
      }
      if matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.subscribers.is_empty() && st.ring.is_empty()
      {
        st.stage_completed = true;
      }
      st.draining = false;
      (None, Vec::new(), None)
    })
  }
}

impl<T: Clone + Send + Sync + 'static> Publisher<T> for FanoutPublisherBridge<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let mut sub_opt = Some(subscriber.clone());
    let (outcome, prev_entry) = self.state.with(|st| {
      if let Some(err) = st.stage_failed.clone() {
        return (Err(Some(err)), None);
      }
      if st.stage_completed || (matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.ring.is_empty()) {
        return (Err(None), None);
      }
      let id = st.next_sub_id;
      st.next_sub_id += 1;
      st.ever_subscribed = true;
      let prev = sub_opt.take().and_then(|sub| {
        let mut entry = FanoutSubEntry {
          subscriber: sub,
          cursor: 0,
          demand: BoundaryDemand::zero(),
          subscribing: true,
          pending_error: None,
        };
        st.ring.init_cursor(&mut entry);
        st.subscribers.insert(id, entry)
      });
      (Ok(id), prev)
    });
    drop(prev_entry);
    drop(sub_opt);

    match outcome {
      | Ok(sub_id) => {
        let weak = self.self_ref.with(|slot| slot.clone());
        if let Some(bridge) = weak {
          let sub: Box<dyn Subscription> = Box::new(FanoutSubscription { bridge, sub_id });
          if let Err(error) = StreamError::catching(|| subscriber.on_subscribe(Arc::from(sub))).flatten() {
            self.cancel_sub(sub_id);
            return Err(error);
          }
        }
        self.state.with(|st| {
          if let Some(entry) = st.subscribers.get_mut(&sub_id) {
            entry.subscribing = false;
            st.enqueue_ready(sub_id);
          }
        });
        self.drain();
      },
      | Err(Some(err)) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub))?;
        subscriber.on_error(err)?;
      },
      | Err(None) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub))?;
        subscriber.on_complete()?;
      },
    }
    Ok(())
  }
}
