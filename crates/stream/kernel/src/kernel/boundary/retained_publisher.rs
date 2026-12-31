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

//! `RetainedPublisher` keeping `Source::from_publisher` boundaries alive until termination/cancel
//! or abrupt materializer shutdown.

use alloc::boxed::Box;
use core::{any::Any, mem};

use fraktor_stream_domain::boundary::BoundarySubscriber;
use portable_atomic::{AtomicBool, Ordering};

use super::{
  subscriber::{cancel_and_release, signal_and_release},
  NoopSubscription, Publisher, Subscriber, Subscription,
};
use crate::kernel::{
  error::{AbruptTerminationError, MaterializerError, StreamError},
  materializer::{RetainedRegistry, RetentionHandle, StreamMaterializer},
  sync::{Arc, LockCell, Weak},
  traversal::TrackSubscription,
};

// When both locks are needed, take the subscriber state before this slot.
// Move the upstream out before invoking it or releasing its last reference.
type UpstreamSlot = Arc<LockCell<Option<Arc<dyn Subscription>>>>;

struct RetainedSubState<T> {
  upstream: UpstreamSlot,
  downstream: Option<Arc<dyn Subscriber<T>>>,
  subscribed: bool,
  subscribing: bool,
  terminated: bool,
  deferred_abort: Option<StreamError>,
}

impl<T> Drop for RetainedSubState<T> {
  /// A publisher may forget its subscriber before the end. Both ends belong to the user, and a subscriber that has
  /// saved its subscription still shares the slot of the upstream.
  fn drop(&mut self) {
    let nothing = Arc::new(LockCell::new(None));
    let (upstream, downstream) = (mem::replace(&mut self.upstream, nothing), self.downstream.take());
    StreamError::run_cleanup(move || downstream);
    StreamError::run_cleanup(move || upstream);
  }
}

impl<T: Send + 'static> RetainedSubState<T> {
  fn abort_shared(shared: &LockCell<Self>, reason: StreamError) {
    let (up, down, needs_noop_subscribe) = shared.with(|st| {
      if st.terminated || st.deferred_abort.is_some() {
        return (None, None, false);
      }
      if st.subscribing {
        // Defer downstream on_error until inner on_subscribe returns so we never interleave.
        st.deferred_abort = Some(reason.clone());
        return (st.upstream.with(Option::take), None, false);
      }
      st.terminated = true;
      let needs_noop = !st.subscribed;
      st.subscribed = true;
      (st.upstream.with(Option::take), st.downstream.take(), needs_noop)
    });
    StreamError::run_cleanup(move || cancel_and_release(up));
    let told = signal_and_release(down, |down_sub| {
      if needs_noop_subscribe {
        let noop: Box<dyn Subscription> = Box::new(NoopSubscription);
        down_sub.on_subscribe(Arc::from(noop))?;
      }
      down_sub.on_error(reason)
    });
    StreamError::run_cleanup(move || told);
  }
}

struct ReleasingSubscription<T> {
  // A publisher may release its subscriber immediately after on_subscribe. Keep the
  // upstream alive independently, without owning the downstream that stores this handle.
  upstream: UpstreamSlot,
  shared: Weak<LockCell<RetainedSubState<T>>>,
  retention: Option<Arc<RetentionHandle>>,
}

impl<T: Send + 'static> Subscription for ReleasingSubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    let upstream = self.upstream.with(|slot| slot.clone());
    upstream.map_or(Ok(()), |up| up.request(n))
  }

  fn cancel(&self) -> Result<(), StreamError> {
    let (up, down, deferred) = match self.shared.upgrade() {
      | Some(shared) => shared.with(|st| {
        st.terminated = true;
        (st.upstream.with(Option::take), st.downstream.take(), st.deferred_abort.take())
      }),
      | None => (self.upstream.with(Option::take), None, None),
    };
    StreamError::run_cleanup(move || down);
    StreamError::run_cleanup(move || deferred);
    // The subscription may only hold a weak reference to the retained publisher.
    let cancelled = cancel_and_release(up);
    if let Some(handle) = &self.retention {
      handle.release();
    }
    cancelled
  }
}

struct ReleasingSubscriber<T> {
  shared: Arc<LockCell<RetainedSubState<T>>>,
  retention: Option<Arc<RetentionHandle>>,
}

impl<T> ReleasingSubscriber<T> {
  // The subscriber itself rejected the signal. Cancel without sending it another callback.
  fn detach(&self) {
    let (up, down, deferred) = self.shared.with(|st| {
      st.subscribing = false;
      st.terminated = true;
      (st.upstream.with(Option::take), st.downstream.take(), st.deferred_abort.take())
    });
    StreamError::run_cleanup(move || down);
    StreamError::run_cleanup(move || deferred);
    StreamError::run_cleanup(move || cancel_and_release(up));
    if let Some(handle) = &self.retention {
      handle.release();
    }
  }
}

impl<T: Send + 'static> Subscriber<T> for ReleasingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let (upstream, down, replaced) = self.shared.with(|st| {
      // The first subscription stays (Reactive Streams 2.5, `ActorGraphInterpreter.scala:293-294`).
      if st.deferred_abort.is_some() || st.terminated || st.subscribed {
        return (None, None, None);
      }
      st.subscribing = true;
      st.subscribed = true;
      let replaced = st.upstream.with(|slot| slot.replace(subscription.clone()));
      (Some(st.upstream.clone()), st.downstream.clone(), replaced)
    });
    drop(replaced);
    let Some(upstream) = upstream else {
      return cancel_and_release(Some(subscription));
    };
    // The slot has it. This handle would be the last one behind a subscriber that leaves at once.
    StreamError::run_cleanup(move || subscription);
    let subscribed = down.map_or(Ok(()), |inner_sub| {
      let wrapped: Box<dyn Subscription> = Box::new(ReleasingSubscription {
        upstream,
        shared: Arc::downgrade(&self.shared),
        retention: self.retention.clone(),
      });
      StreamError::catching(|| inner_sub.on_subscribe(Arc::from(wrapped))).flatten()
    });
    if let Err(error) = subscribed {
      self.detach();
      return Err(error);
    }
    let deferred = self.shared.with(|st| {
      st.subscribing = false;
      if st.terminated {
        return None;
      }
      let reason = st.deferred_abort.take()?;
      st.terminated = true;
      st.downstream.take().map(|sub| (sub, reason))
    });
    if let Some((down_sub, reason)) = deferred {
      return signal_and_release(Some(down_sub), |sub| sub.on_error(reason));
    }
    Ok(())
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    let down =
      self.shared.with(|st| if st.terminated || st.deferred_abort.is_some() { None } else { st.downstream.clone() });
    if let Some(inner_sub) = down {
      if let Err(error) = StreamError::catching(|| inner_sub.on_next(element)).flatten() {
        self.detach();
        return Err(error);
      }
    }
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.deferred_abort.is_some() {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.with(Option::take), st.downstream.take())
      }
    });
    StreamError::run_cleanup(move || up);
    let result = signal_and_release(down, |sub| sub.on_error(error));
    if let Some(handle) = &self.retention {
      handle.release();
    }
    result
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.deferred_abort.is_some() {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.with(Option::take), st.downstream.take())
      }
    });
    StreamError::run_cleanup(move || up);
    let result = signal_and_release(down, |sub| sub.on_complete());
    if let Some(handle) = &self.retention {
      handle.release();
    }
    result
  }
}

/// Adapts an external [`Publisher`] so each subscription owns its own retention and
/// shutdown abort hook in [`StreamMaterializer`](crate::kernel::materializer::StreamMaterializer).
pub(crate) struct RetainedPublisher<T> {
  inner: Arc<dyn Publisher<T>>,
  owner: Option<(Weak<RetainedRegistry>, Arc<AtomicBool>)>,
  track: Option<TrackSubscription>,
  subscriber: BoundarySubscriber,
}

impl<T: Send + 'static> RetainedPublisher<T> {
  pub(crate) fn new(
    inner: Arc<dyn Publisher<T>>,
    materializer: Option<&StreamMaterializer>,
    track: TrackSubscription,
  ) -> Self {
    let owner = materializer.map(|mat| (mat.registry_weak(), mat.shutdown_flag_arc()));
    Self { inner, owner, track: Some(track), subscriber: BoundarySubscriber::Direct }
  }

  /// The subscriber is an island. It subscribes when its actor starts, also behind the shutdown of the
  /// materializer (`ActorGraphInterpreter.scala:182`). The shutdown stops the actor, and that stop alone
  /// fails the stages and cancels the publisher (`ActorGraphInterpreter.scala:1063-1081`).
  pub(crate) const fn for_island(mut self) -> Self {
    self.subscriber = BoundarySubscriber::Island;
    self
  }

  /// A virtual handoff has no registry of its own. It still needs the handshake and
  /// termination state so a failed publisher cannot strand or double-signal a waiter.
  pub(crate) fn attach(inner: Arc<dyn Publisher<T>>, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    Self { inner, owner: None, track: None, subscriber: BoundarySubscriber::Direct }.subscribe(subscriber)
  }

  fn retain(&self, shared: &Arc<LockCell<RetainedSubState<T>>>) -> Result<Option<Arc<RetentionHandle>>, StreamError> {
    let Some((registry, shutdown)) = &self.owner else { return Ok(None) };
    let Some(registry) = registry.upgrade() else {
      return self.without_registry(shutdown.load(Ordering::Acquire));
    };
    let holder: Box<dyn Any + Send + Sync> = Box::new(self.inner.clone());
    let shared = shared.clone();
    let on_shutdown = Box::new(move || {
      let reason = StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly"));
      RetainedSubState::abort_shared(&shared, reason);
    });
    RetainedRegistry::try_retain_with_hooks(&registry, Arc::from(holder), Some(on_shutdown), None)
      .map_or_else(|_| self.without_registry(true), |retention| Ok(Some(retention)))
  }

  /// Nothing retains the subscription. That refuses a subscriber whose subscription nobody else would end.
  fn without_registry(&self, shut_down: bool) -> Result<Option<Arc<RetentionHandle>>, StreamError> {
    if self.subscriber.may_subscribe(shut_down) {
      Ok(None)
    } else {
      Err(StreamError::from_error(MaterializerError::ShutDown))
    }
  }
}

impl<T: Send + 'static> Publisher<T> for RetainedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let shared = Arc::new(LockCell::new(RetainedSubState {
      upstream: Arc::new(LockCell::new(None)),
      downstream: Some(subscriber.clone()),
      subscribed: false,
      subscribing: false,
      terminated: false,
      deferred_abort: None,
    }));
    let retention = match self.retain(&shared) {
      | Ok(handle) => handle,
      | Err(reason) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub))?;
        return subscriber.on_error(reason);
      },
    };
    let tracked = self.track.as_ref().map_or(Ok(()), |track| {
      let rollback = shared.clone();
      let release = retention.clone();
      track(Box::new(move |reason| {
        RetainedSubState::abort_shared(&rollback, reason);
        if let Some(handle) = release {
          handle.release();
        }
      }))
    });
    let result = tracked.and_then(|()| {
      let wrapped: Box<dyn Subscriber<T>> =
        Box::new(ReleasingSubscriber { shared: shared.clone(), retention: retention.clone() });
      StreamError::catching(|| self.inner.subscribe(Arc::from(wrapped))).flatten()
    });
    if let Err(reason) = &result {
      RetainedSubState::abort_shared(&shared, reason.clone());
      if let Some(handle) = retention {
        handle.release();
      }
    }
    result
  }
}
