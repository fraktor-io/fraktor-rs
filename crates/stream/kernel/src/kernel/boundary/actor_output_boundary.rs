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

//! Island output boundary (`ActorOutputBoundary`, `ActorGraphInterpreter.scala:426-607`).

use alloc::boxed::Box;
use core::mem;

use fraktor_stream_domain::boundary::BoundaryDemand;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  buffer::{release, ElementBuffer},
  error::{AdditionalSubscriberError, SpecViolationError, StreamError},
  sync::{Arc, LockCell, Weak},
};

type DemandHook = Arc<dyn Fn(i64) + Send + Sync>;
type CancelHook = Arc<dyn Fn() + Send + Sync>;

struct OutputBoundaryState<T> {
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  subscribing: bool,
  draining: bool,
  demand: BoundaryDemand,
  pending_elements: ElementBuffer<T>,
  upstream_completed: bool,
  upstream_error: Option<StreamError>,
  fail_after_drain: bool,
  downstream_cancelled: bool,
  delivered: u64,
  total_requested: u64,
  failed: bool,
  terminal_sent: bool,
  on_demand: Option<DemandHook>,
  on_cancel: Option<CancelHook>,
}

enum DrainItem<T> {
  Next(T),
  Complete,
  Error(StreamError),
}

// Each of these may run a destructor of the user.
impl<T> Drop for OutputBoundaryState<T> {
  fn drop(&mut self) {
    release(self.subscriber.take());
    release(self.upstream_error.take());
    release(self.on_demand.take());
    release(self.on_cancel.take());
  }
}

impl<T> OutputBoundaryState<T> {
  fn take_delivery(&mut self) -> Option<(Arc<dyn Subscriber<T>>, DrainItem<T>)> {
    let item = self.next_item();
    if item.is_none() || self.terminal_sent {
      self.draining = false;
    }
    let item = item?;
    let subscriber = if self.terminal_sent { self.subscriber.take() } else { self.subscriber.clone() };
    subscriber.map(|sub| (sub, item))
  }

  fn next_item(&mut self) -> Option<DrainItem<T>> {
    if self.subscribing || self.terminal_sent || self.subscriber.is_none() {
      return None;
    }
    if self.failed && (!self.fail_after_drain || self.pending_elements.is_empty()) {
      self.terminal_sent = true;
      return self.upstream_error.take().map(DrainItem::Error);
    }
    if self.downstream_cancelled {
      return None;
    }
    if !self.pending_elements.is_empty() {
      let next_demand = self.demand.consume_one()?;
      let elem = self.pending_elements.pop_front()?;
      self.demand = next_demand;
      self.delivered += 1;
      return Some(DrainItem::Next(elem));
    }
    if self.upstream_completed {
      self.terminal_sent = true;
      return Some(self.upstream_error.take().map_or(DrainItem::Complete, DrainItem::Error));
    }
    None
  }
}

struct OutputBoundarySubscription<T> {
  boundary: Weak<ActorOutputBoundary<T>>,
}

impl<T: Send + 'static> Subscription for OutputBoundarySubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    if let Some(boundary) = self.boundary.upgrade() {
      boundary.request_more(n);
    }
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    if let Some(boundary) = self.boundary.upgrade() {
      boundary.cancel_downstream();
    }
    Ok(())
  }
}

/// Output boundary publisher backed by [`BoundaryDemand`] and closed-section [`LockCell`].
///
/// The subscription handle holds only a [`Weak`] reference back to this boundary while
/// [`StreamMaterializer`](crate::kernel::materializer::StreamMaterializer) owns the boundary,
/// keeping the attached [`Subscriber`] alive without forming an `Arc` cycle. All subscriber
/// notifications are serialized through a single non-reentrant `drain` loop strictly outside
/// the lock.
pub struct ActorOutputBoundary<T> {
  self_ref: LockCell<Option<Weak<Self>>>,
  state: LockCell<OutputBoundaryState<T>>,
}

impl<T: Send + 'static> ActorOutputBoundary<T> {
  /// Creates an `Arc<ActorOutputBoundary<T>>` with zero initial demand.
  #[must_use]
  pub fn new() -> Arc<Self> {
    let boundary = Arc::new(Self {
      self_ref: LockCell::new(None),
      state: LockCell::new(OutputBoundaryState {
        subscriber: None,
        subscribing: false,
        draining: false,
        demand: BoundaryDemand::zero(),
        pending_elements: ElementBuffer::new(),
        upstream_completed: false,
        upstream_error: None,
        fail_after_drain: false,
        downstream_cancelled: false,
        delivered: 0,
        total_requested: 0,
        failed: false,
        terminal_sent: false,
        on_demand: None,
        on_cancel: None,
      }),
    });
    let weak = Arc::downgrade(&boundary);
    let prev = boundary.self_ref.with(|slot| slot.replace(weak));
    drop(prev);
    boundary
  }

  /// Registers hooks invoked strictly outside internal locks when downstream requests demand or
  /// cancels (`ActorOutputBoundary` `RequestMore` / `Cancel`,
  /// `ActorGraphInterpreter.scala:584-603`).
  ///
  /// If demand is already positive or downstream has already cancelled, the corresponding hook is
  /// invoked immediately outside the lock so no signal is missed.
  pub fn set_signal_hooks(&self, on_demand: Arc<dyn Fn(i64) + Send + Sync>, on_cancel: Arc<dyn Fn() + Send + Sync>) {
    let demand_probe = on_demand.clone();
    let cancel_probe = on_cancel.clone();
    let (prev_demand, prev_cancel, rem, cancelled, terminal) = self.state.with(|st| {
      let prev_demand = st.on_demand.replace(on_demand);
      let prev_cancel = st.on_cancel.replace(on_cancel);
      (prev_demand, prev_cancel, st.demand.remaining(), st.downstream_cancelled, st.terminal_sent)
    });
    release(prev_demand);
    release(prev_cancel);
    if terminal || cancelled {
      self.release_hooks();
      release(demand_probe);
      if cancelled {
        cancel_probe();
      }
      return;
    }
    if rem > 0 {
      demand_probe(rem);
    }
  }

  /// Enqueues an upstream element to be emitted only when downstream demand > 0.
  pub fn offer_upstream(&self, element: T) {
    let mut rejected = Some(element);
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        if let Some(elem) = rejected.take() {
          st.pending_elements.push_back(elem);
        }
      }
    });
    release(rejected);
    drop(self.drain());
  }

  /// Signals upstream completion (`ActorGraphInterpreter.scala:517-525`).
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
      }
    });
    drop(self.drain());
  }

  /// Signals immediate upstream failure without waiting for demand
  /// (`ActorGraphInterpreter.scala:527-535`).
  pub fn fail_upstream(&self, error: StreamError) {
    let mut rejected_error = Some(error);
    let dropped_elements = self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
        st.upstream_error = rejected_error.take();
        st.fail_after_drain = false;
        st.failed = true;
        mem::take(&mut st.pending_elements)
      } else {
        ElementBuffer::new()
      }
    });
    drop(dropped_elements);
    release(rejected_error);
    drop(self.drain());
  }

  /// Abruptly terminates this boundary (e.g., on materializer shutdown), discarding any buffered
  /// elements even if upstream already signalled completion, as long as downstream has not yet
  /// received a terminal signal or cancelled.
  pub fn abort(&self, error: StreamError) {
    let mut rejected_error = Some(error);
    let (dropped_elements, prev_error) = self.state.with(|st| {
      if !st.downstream_cancelled && !st.terminal_sent {
        st.upstream_completed = true;
        let prev = st.upstream_error.take();
        st.upstream_error = rejected_error.take();
        st.fail_after_drain = false;
        st.failed = true;
        (mem::take(&mut st.pending_elements), prev)
      } else {
        (ElementBuffer::new(), None)
      }
    });
    drop(dropped_elements);
    release(prev_error);
    release(rejected_error);
    drop(self.drain());
  }

  /// Signals upstream failure after all already-queued elements are delivered on demand.
  pub fn fail_after_pending_elements(&self, error: StreamError) {
    let mut rejected_error = Some(error);
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
        st.upstream_error = rejected_error.take();
        st.fail_after_drain = true;
        st.failed = true;
      }
    });
    release(rejected_error);
    drop(self.drain());
  }

  /// Processes `Subscription::request(elements)` (`ActorGraphInterpreter.scala:584-594`).
  pub fn request_more(&self, elements: i64) {
    let (dropped_elements, demand_hook, dropped_demand, cancel_hook) = self.state.with(|st| {
      if st.downstream_cancelled || st.terminal_sent {
        return (ElementBuffer::new(), None, None, None);
      }
      match st.demand.add_saturating(elements) {
        | Ok(next) => {
          st.demand = next;
          st.total_requested = st.total_requested.saturating_add(elements as u64);
          (ElementBuffer::new(), st.on_demand.clone(), None, None)
        },
        | Err(_) => {
          st.downstream_cancelled = true;
          st.upstream_completed = true;
          st.fail_after_drain = false;
          st.failed = true;
          if st.upstream_error.is_none() {
            st.upstream_error = Some(StreamError::from_error(SpecViolationError::non_positive_request()));
          }
          (mem::take(&mut st.pending_elements), None, st.on_demand.take(), st.on_cancel.take())
        },
      }
    });
    drop(dropped_elements);
    release(dropped_demand);
    if self.drain().is_ok() {
      if let Some(hook) = demand_hook {
        hook(elements);
      }
    }
    if let Some(hook) = cancel_hook {
      hook();
    }
  }

  /// Processes `Subscription::cancel()` (`ActorGraphInterpreter.scala:596-603`).
  pub fn cancel_downstream(&self) {
    let (dropped_elements, dropped_error, dropped_sub, dropped_demand, cancel_hook) = self.state.with(|st| {
      st.downstream_cancelled = true;
      (
        mem::take(&mut st.pending_elements),
        st.upstream_error.take(),
        st.subscriber.take(),
        st.on_demand.take(),
        st.on_cancel.take(),
      )
    });
    drop(dropped_elements);
    release(dropped_error);
    release(dropped_sub);
    release(dropped_demand);
    if let Some(hook) = cancel_hook {
      hook();
    }
  }

  /// Returns current remaining downstream demand.
  #[must_use]
  pub fn remaining_demand(&self) -> i64 {
    self.state.with(|st| st.demand.remaining())
  }

  /// Returns total elements delivered to the downstream subscriber.
  #[must_use]
  pub fn delivered_count(&self) -> u64 {
    self.state.with(|st| st.delivered)
  }

  /// Returns total elements requested by the downstream subscriber.
  #[must_use]
  pub fn total_requested(&self) -> u64 {
    self.state.with(|st| st.total_requested)
  }

  /// Returns whether downstream has cancelled.
  #[must_use]
  pub fn is_downstream_cancelled(&self) -> bool {
    self.state.with(|st| st.downstream_cancelled)
  }

  /// Returns whether upstream has completed.
  #[must_use]
  pub fn is_upstream_completed(&self) -> bool {
    self.state.with(|st| st.upstream_completed)
  }

  /// Returns whether the output boundary entered a failed terminal state.
  #[must_use]
  pub fn is_failed(&self) -> bool {
    self.state.with(|st| st.failed)
  }

  fn release_hooks(&self) {
    let (on_demand, on_cancel) = self.state.with(|st| (st.on_demand.take(), st.on_cancel.take()));
    release(on_demand);
    release(on_cancel);
  }

  fn drain(&self) -> Result<(), StreamError> {
    let acquired = self.state.with(|st| {
      if st.draining || st.subscribing || st.terminal_sent {
        return false;
      }
      st.draining = true;
      true
    });
    if !acquired {
      return Ok(());
    }

    loop {
      let Some((sub, item)) = self.state.with(OutputBoundaryState::take_delivery) else {
        break;
      };
      match item {
        | DrainItem::Next(elem) => {
          if let Err(error) = StreamError::catching(|| sub.on_next(elem)).flatten() {
            self.cancel_downstream();
            self.state.with(|st| st.draining = false);
            return Err(error);
          }
        },
        | DrainItem::Complete => {
          self.release_hooks();
          let heard = StreamError::catching(|| sub.on_complete()).flatten();
          release(sub);
          return heard;
        },
        | DrainItem::Error(err) => {
          self.release_hooks();
          let heard = StreamError::catching(|| sub.on_error(err)).flatten();
          release(sub);
          return heard;
        },
      }
    }
    Ok(())
  }
}

impl<T: Send + 'static> Publisher<T> for ActorOutputBoundary<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let mut pending_sub = Some(subscriber.clone());
    let (accepted, prev_subscriber) = self.state.with(|st| {
      if st.subscriber.is_none() && !st.subscribing && !st.downstream_cancelled && !st.terminal_sent {
        st.subscribing = true;
        let prev = pending_sub.take().and_then(|s| st.subscriber.replace(s));
        (true, prev)
      } else {
        (false, None)
      }
    });
    release(pending_sub);
    release(prev_subscriber);
    if accepted {
      let weak = self.self_ref.with(|slot| slot.clone());
      if let Some(boundary) = weak {
        let sub: Box<dyn Subscription> = Box::new(OutputBoundarySubscription { boundary });
        if let Err(error) = StreamError::catching(|| subscriber.on_subscribe(Arc::from(sub))).flatten() {
          self.cancel_downstream();
          return Err(error);
        }
      }
      self.state.with(|st| {
        st.subscribing = false;
      });
      self.drain()?;
    } else {
      let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(sub))?;
      subscriber.on_error(StreamError::from_error(AdditionalSubscriberError::new("ActorOutputBoundary")))?;
    }
    Ok(())
  }
}
