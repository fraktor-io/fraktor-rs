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
use core::any::Any;

use portable_atomic::{AtomicBool, Ordering};

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::{AbruptTerminationError, MaterializerError, StreamError},
  materializer::{RetainedRegistry, RetentionHandle},
  sync::{Arc, LockCell, Weak},
};

struct RetainedSubState<T> {
  upstream: Option<Arc<dyn Subscription>>,
  downstream: Option<Arc<dyn Subscriber<T>>>,
  subscribed: bool,
  subscribing: bool,
  terminated: bool,
  deferred_abort: Option<StreamError>,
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
        return (st.upstream.take(), None, false);
      }
      st.terminated = true;
      let needs_noop = !st.subscribed;
      st.subscribed = true;
      (st.upstream.take(), st.downstream.take(), needs_noop)
    });
    if let Some(sub) = up {
      StreamError::run_cleanup(|| sub.cancel());
    }
    if let Some(down_sub) = down {
      if needs_noop_subscribe {
        let noop: Box<dyn Subscription> = Box::new(NoopSubscription);
        StreamError::run_cleanup(|| down_sub.on_subscribe(Arc::from(noop)));
      }
      StreamError::run_cleanup(|| down_sub.on_error(reason));
    }
  }
}

struct ReleasingSubscription<T> {
  shared: Arc<LockCell<RetainedSubState<T>>>,
  inner: Arc<dyn Subscription>,
  retention: Arc<RetentionHandle>,
}

impl<T: Send + 'static> Subscription for ReleasingSubscription<T> {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    let active = self.shared.with(|st| !st.terminated && st.deferred_abort.is_none());
    if active {
      self.inner.request(n)?;
    }
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    let (up, down) = self.shared.with(|st| {
      st.terminated = true;
      (st.upstream.take(), st.downstream.take())
    });
    drop(down);
    // The subscription may only hold a weak reference to the retained publisher.
    let cancelled = StreamError::catching(|| up.as_ref().unwrap_or(&self.inner).cancel()).flatten();
    self.retention.release();
    cancelled
  }
}

struct ReleasingSubscriber<T> {
  shared: Arc<LockCell<RetainedSubState<T>>>,
  retention: Arc<RetentionHandle>,
}

impl<T: Send + 'static> Subscriber<T> for ReleasingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let (refused, down, replaced) = self.shared.with(|st| {
      // The first subscription stays (Reactive Streams 2.5, `ActorGraphInterpreter.scala:293-294`).
      if st.deferred_abort.is_some() || st.terminated || st.subscribed {
        return (true, None, None);
      }
      st.subscribing = true;
      st.subscribed = true;
      (false, st.downstream.clone(), st.upstream.replace(subscription.clone()))
    });
    drop(replaced);
    if refused {
      return subscription.cancel();
    }
    let subscribed = down.map_or(Ok(()), |inner_sub| {
      let wrapped: Box<dyn Subscription> = Box::new(ReleasingSubscription {
        shared: self.shared.clone(),
        inner: subscription,
        retention: self.retention.clone(),
      });
      StreamError::catching(|| inner_sub.on_subscribe(Arc::from(wrapped))).flatten()
    });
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
      return subscribed.and(StreamError::catching(|| down_sub.on_error(reason)).flatten());
    }
    if let Err(error) = &subscribed {
      RetainedSubState::abort_shared(&self.shared, error.clone());
      self.retention.release();
    }
    subscribed
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    let down =
      self.shared.with(|st| if st.terminated || st.deferred_abort.is_some() { None } else { st.downstream.clone() });
    if let Some(inner_sub) = down {
      inner_sub.on_next(element)?;
    }
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.deferred_abort.is_some() {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.take(), st.downstream.take())
      }
    });
    drop(up);
    let result = down.map_or(Ok(()), |sub| StreamError::catching(|| sub.on_error(error)).flatten());
    self.retention.release();
    result
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.deferred_abort.is_some() {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.take(), st.downstream.take())
      }
    });
    drop(up);
    let result = down.map_or(Ok(()), |sub| StreamError::catching(|| sub.on_complete()).flatten());
    self.retention.release();
    result
  }
}

/// Adapts an external [`Publisher`] so each subscription owns its own retention and
/// shutdown abort hook in [`StreamMaterializer`](crate::kernel::materializer::StreamMaterializer).
pub(crate) struct RetainedPublisher<T> {
  inner: Arc<dyn Publisher<T>>,
  registry: Weak<RetainedRegistry>,
  shutdown_flag: Arc<AtomicBool>,
}

impl<T: Send + 'static> RetainedPublisher<T> {
  fn refuse_after_shutdown(subscriber: &dyn Subscriber<T>) -> Result<(), StreamError> {
    let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
    let subscribed = StreamError::catching(|| subscriber.on_subscribe(Arc::from(sub))).flatten();
    let reason = StreamError::from_error(MaterializerError::ShutDown);
    subscribed.and(StreamError::catching(|| subscriber.on_error(reason)).flatten())
  }

  /// Wraps `inner` with the retention `registry` and explicit `shutdown_flag`.
  #[must_use]
  pub(crate) fn new(
    inner: Arc<dyn Publisher<T>>,
    registry: Weak<RetainedRegistry>,
    shutdown_flag: Arc<AtomicBool>,
  ) -> Self {
    Self { inner, registry, shutdown_flag }
  }
}

impl<T: Send + 'static> Publisher<T> for RetainedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let Some(reg) = self.registry.upgrade() else {
      if self.shutdown_flag.load(Ordering::Acquire) {
        Self::refuse_after_shutdown(&*subscriber)?;
      } else {
        // Materializer was dropped without explicit shutdown(): connect directly to the owned
        // upstream.
        self.inner.subscribe(subscriber)?;
      }
      return Ok(());
    };
    let shared = Arc::new(LockCell::new(RetainedSubState {
      upstream: None,
      downstream: Some(subscriber.clone()),
      subscribed: false,
      subscribing: false,
      terminated: false,
      deferred_abort: None,
    }));
    let holder: Box<dyn Any + Send + Sync> = Box::new(self.inner.clone());
    let shared_for_shutdown = shared.clone();
    let on_shutdown: Box<dyn FnOnce() + Send> = Box::new(move || {
      let reason = StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly"));
      RetainedSubState::abort_shared(&shared_for_shutdown, reason);
    });
    match RetainedRegistry::try_retain_with_hooks(&reg, Arc::from(holder), Some(on_shutdown), None) {
      | Ok(retention) => {
        let wrapped: Box<dyn Subscriber<T>> =
          Box::new(ReleasingSubscriber { shared: shared.clone(), retention: retention.clone() });
        if let Err(error) = StreamError::catching(|| self.inner.subscribe(Arc::from(wrapped))).flatten() {
          RetainedSubState::abort_shared(&shared, error.clone());
          retention.release();
          return Err(error);
        }
      },
      | Err(_on_shutdown) => {
        Self::refuse_after_shutdown(&*subscriber)?;
      },
    }
    Ok(())
  }
}
