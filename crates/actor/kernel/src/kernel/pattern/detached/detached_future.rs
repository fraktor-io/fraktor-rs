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

//! The waiting side of a detached future.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use super::detached_outcome::DetachedOutcome;
use super::detached_run::DetachedRun;
use super::outcome_callback::OutcomeCallback;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "detached_future_test.rs"]
mod tests;

/// The outcome of work that a dispatcher runs to its end.
///
/// [`start`](Self::start) polls the work once on the caller, as a Pekko plugin
/// runs its method up to the first asynchronous step on the thread of its actor,
/// and each later poll is a task of the dispatcher. The work goes on when this
/// value is dropped, and when the actor system ends or is dropped, as long as
/// something still holds a waker of it. A result that nobody waits for is dropped.
///
/// The one that wakes the work may hold a lock that the work takes. So a dispatcher of a
/// system never polls or drops the work on that stack while the system exists, also when
/// it runs its tasks on the thread that brings them. An executor of no system, such as
/// [`InlineTaskExecutor`](crate::kernel::actor::scheduler::InlineTaskExecutor), does both
/// there.
///
/// A panic of the work is its outcome, as an exception fails a Scala `Future`. So is
/// the failure of a dispatcher that refuses a poll, and the work is then dropped.
/// Work that nothing can wake any more is dropped, and this value then never
/// ends, as a Pekko promise that nobody completes.
///
/// # Examples
///
/// ```
/// # use fraktor_actor_port::ExecutionHost;
/// # struct Host;
/// # impl ExecutionHost for Host {
/// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
/// #     body();
/// #     Ok(())
/// #   }
/// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
/// #     panic!("resumed")
/// #   }
/// #   fn context_id(&self) -> Option<usize> {
/// #     None
/// #   }
/// #
/// #   fn random_u64(&self) -> u64 {
/// #     0x5eed
/// #   }
/// # }
/// # fraktor_actor_port::define_execution_host!(Host);
/// use core::future::ready;
///
/// use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
/// use fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture;
/// use fraktor_actor_kernel::kernel::sync::Arc;
///
/// let dispatcher: Arc<dyn TaskExecutor> =
///   Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
/// // The write has started, and it ends also when nobody waits for it.
/// drop(DetachedFuture::start(ready(42), dispatcher));
/// ```
pub struct DetachedFuture<T> {
  outcome: Arc<DetachedOutcome<T>>,
}

impl<T: Send + 'static> DetachedFuture<T> {
  /// Starts `work`, whose later polls `dispatcher` runs.
  pub fn start(work: impl Future<Output = T> + Send + 'static, dispatcher: Arc<dyn TaskExecutor>) -> Self {
    let outcome = Arc::new(DetachedOutcome::new());
    DetachedRun::start(work, dispatcher, Arc::clone(&outcome));
    Self { outcome }
  }

  /// Has `executor` call `callback` with the outcome.
  ///
  /// It stands for `onComplete` of a Scala `Future`. The one that ends the work hands
  /// the call to `executor`, or the caller does when the work has ended already. With
  /// an [`InlineTaskExecutor`](crate::kernel::actor::scheduler::InlineTaskExecutor) that
  /// one also runs it, as under `ExecutionContext.parasitic`.
  ///
  /// A panic of `callback` is reported to `executor`. An executor that refuses the call
  /// reports that, and the callback goes unheard. It also goes with work that nothing can
  /// wake any more.
  ///
  /// # Panics
  ///
  /// Panics when a poll of this value has returned the outcome.
  pub fn on_complete(
    self,
    callback: impl FnOnce(Result<T, ActorError>) + Send + 'static,
    executor: Arc<dyn TaskExecutor>,
  ) {
    self.outcome.call(OutcomeCallback::new(callback, executor));
  }
}

impl<T> Future for DetachedFuture<T> {
  type Output = Result<T, ActorError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    self.outcome.poll(context.waker())
  }
}

impl<T> Drop for DetachedFuture<T> {
  fn drop(&mut self) {
    self.outcome.waiter_goes();
  }
}
