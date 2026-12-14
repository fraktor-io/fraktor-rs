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

use alloc::{boxed::Box, collections::VecDeque};
use core::mem;

use fraktor_stream_kernel_domain::boundary::BoundaryDemand;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::{SpecViolationError, StreamError},
  materializer::RetainedRegistry,
  sync::{Arc, LockCell, Weak},
};

type DemandHook = Arc<dyn Fn(i64) + Send + Sync>;
type CancelHook = Arc<dyn Fn() + Send + Sync>;

struct OutputBoundaryState<T> {
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  subscribing: bool,
  draining: bool,
  demand: BoundaryDemand,
  pending_elements: VecDeque<T>,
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

struct OutputBoundarySubscription<T> {
  boundary: Weak<ActorOutputBoundary<T>>,
}

impl<T: Send + 'static> Subscription for OutputBoundarySubscription<T> {
  fn request(&self, n: i64) {
    if let Some(boundary) = self.boundary.upgrade() {
      boundary.request_more(n);
    }
  }

  fn cancel(&self) {
    if let Some(boundary) = self.boundary.upgrade() {
      boundary.cancel_downstream();
    }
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
  retention: LockCell<Option<(Weak<RetainedRegistry>, u64)>>,
  state: LockCell<OutputBoundaryState<T>>,
}

impl<T: Send + 'static> ActorOutputBoundary<T> {
  /// Creates an `Arc<ActorOutputBoundary<T>>` with zero initial demand.
  #[must_use]
  pub fn new() -> Arc<Self> {
    let boundary = Arc::new(Self {
      self_ref: LockCell::new(None),
      retention: LockCell::new(None),
      state: LockCell::new(OutputBoundaryState {
        subscriber: None,
        subscribing: false,
        draining: false,
        demand: BoundaryDemand::zero(),
        pending_elements: VecDeque::new(),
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

  /// Registers the materializer retention token to be released automatically on terminal or cancel.
  pub(crate) fn set_retention(&self, registry: Weak<RetainedRegistry>, token: u64) {
    let prev = self.retention.with(|slot| slot.replace((registry, token)));
    drop(prev);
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
    drop(prev_demand);
    drop(prev_cancel);
    if terminal || cancelled {
      let cleared = self.state.with(|st| (st.on_demand.take(), st.on_cancel.take()));
      drop(cleared);
      if cancelled && !terminal {
        cancel_probe();
      }
      return;
    }
    if rem > 0 {
      demand_probe(rem);
    }
  }

  fn release_retention(&self) {
    let entry = self.retention.with(Option::take);
    if let Some((registry, token)) = entry {
      if let Some(reg) = registry.upgrade() {
        reg.release(token);
      }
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
    drop(rejected);
    self.drain();
  }

  /// Signals upstream completion (`ActorGraphInterpreter.scala:517-525`).
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
      }
    });
    self.drain();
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
        VecDeque::new()
      }
    });
    drop(dropped_elements);
    drop(rejected_error);
    self.drain();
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
        (VecDeque::new(), None)
      }
    });
    drop(dropped_elements);
    drop(prev_error);
    drop(rejected_error);
    self.drain();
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
    drop(rejected_error);
    self.drain();
  }

  /// Processes `Subscription::request(elements)` (`ActorGraphInterpreter.scala:584-594`).
  pub fn request_more(&self, elements: i64) {
    let (dropped_elements, demand_hook, dropped_demand, cancel_hook) = self.state.with(|st| {
      if st.downstream_cancelled || st.terminal_sent {
        return (VecDeque::new(), None, None, None);
      }
      match st.demand.add_saturating(elements) {
        | Ok(next) => {
          st.demand = next;
          st.total_requested = st.total_requested.saturating_add(elements as u64);
          (VecDeque::new(), st.on_demand.clone(), None, None)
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
    drop(dropped_demand);
    self.drain();
    if let Some(hook) = demand_hook {
      hook(elements);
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
    drop(dropped_error);
    drop(dropped_sub);
    drop(dropped_demand);
    if let Some(hook) = cancel_hook {
      hook();
    }
    self.release_retention();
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

  fn drain(&self) {
    let acquired = self.state.with(|st| {
      if st.draining || st.subscribing || st.terminal_sent {
        return false;
      }
      st.draining = true;
      true
    });
    if !acquired {
      return;
    }

    loop {
      let (next, dropped_sub) = self.state.with(|st| {
        if st.subscribing || st.terminal_sent || st.subscriber.is_none() {
          st.draining = false;
          return (None, None);
        }
        if st.failed && (!st.fail_after_drain || st.pending_elements.is_empty()) {
          st.terminal_sent = true;
          let sub = st.subscriber.take();
          if let Some(err) = st.upstream_error.take() {
            if let Some(sub) = sub {
              return (Some((sub, DrainItem::Error(err))), None);
            }
          }
          st.draining = false;
          return (None, sub);
        }
        if st.downstream_cancelled {
          st.draining = false;
          return (None, None);
        }
        if !st.pending_elements.is_empty() {
          if let Some(next_demand) = st.demand.consume_one() {
            let Some(elem) = st.pending_elements.pop_front() else {
              st.draining = false;
              return (None, None);
            };
            st.demand = next_demand;
            st.delivered += 1;
            let Some(sub) = st.subscriber.clone() else {
              st.draining = false;
              return (None, None);
            };
            return (Some((sub, DrainItem::Next(elem))), None);
          }
          st.draining = false;
          return (None, None);
        }
        if st.upstream_completed {
          st.terminal_sent = true;
          let Some(sub) = st.subscriber.take() else {
            st.draining = false;
            return (None, None);
          };
          if let Some(err) = st.upstream_error.take() {
            return (Some((sub, DrainItem::Error(err))), None);
          }
          return (Some((sub, DrainItem::Complete)), None);
        }
        st.draining = false;
        (None, None)
      });
      drop(dropped_sub);

      let Some((sub, item)) = next else {
        break;
      };
      match item {
        | DrainItem::Next(elem) => sub.on_next(elem),
        | DrainItem::Complete => {
          let hooks = self.state.with(|st| (st.on_demand.take(), st.on_cancel.take()));
          drop(hooks);
          sub.on_complete();
          self.release_retention();
        },
        | DrainItem::Error(err) => {
          let hooks = self.state.with(|st| (st.on_demand.take(), st.on_cancel.take()));
          drop(hooks);
          sub.on_error(err);
          self.release_retention();
        },
      }
    }
  }
}

impl<T: Send + 'static> Publisher<T> for ActorOutputBoundary<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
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
    drop(pending_sub);
    drop(prev_subscriber);
    if accepted {
      let weak = self.self_ref.with(|slot| slot.clone());
      if let Some(boundary) = weak {
        let sub: Box<dyn Subscription> = Box::new(OutputBoundarySubscription { boundary });
        subscriber.on_subscribe(Arc::from(sub));
      }
      self.state.with(|st| {
        st.subscribing = false;
      });
      self.drain();
    } else {
      let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(sub));
      subscriber.on_error(StreamError::from_message("ActorOutputBoundary only supports one subscriber"));
    }
  }
}
