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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The future of an `ActorContext::pipe_to_self` call, erased.

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

use crate::{
  context::{PipeHandle, PipedRun},
  internal::context::{PipePoller, PipedDelivery},
};

#[cfg(test)]
#[path = "pipe_to_self_request_test.rs"]
mod tests;

/// The adaptation of a piped result, which the actor runs when it receives
/// it.
pub type PipedAdaptation<T> = Box<dyn FnOnce() -> T + Send>;

/// The future of an `ActorContext::pipe_to_self` call with its result
/// adapted, which keeps `ActorContext::pipe_to_self_erased` object-safe.
///
/// Mirrors the `AdaptMessage(value, mapResult)` that Pekko's `pipeToSelf`
/// sends when its future completes (`ActorContextImpl.scala:280-283`): the
/// future resolves to the function applied to its result, unrun, for the
/// actor to run.
pub struct PipeToSelfRequest<T: 'static> {
  adapted: Pin<Box<dyn Future<Output = PipedAdaptation<T>> + Send>>,
}

impl<T: 'static> PipeToSelfRequest<T> {
  /// Erases `future`, whose result `map_result` adapts.
  pub fn new<V: Send + 'static, E: Send + 'static>(
    future: impl Future<Output = Result<V, E>> + Send + 'static,
    map_result: impl FnOnce(Result<V, E>) -> T + Send + 'static,
  ) -> Self {
    let adapted = async move {
      let result = future.await;
      Box::new(move || map_result(result)) as PipedAdaptation<T>
    };
    Self { adapted: Box::pin(adapted) }
  }

  /// Transforms the adapted message type from `T` to `U`.
  pub fn map_target<U: 'static>(self, map: impl FnOnce(T) -> U + Send + 'static) -> PipeToSelfRequest<U> {
    let adapted = self.adapted;
    let mapped = async move {
      let adapt = adapted.await;
      Box::new(move || map(adapt())) as PipedAdaptation<U>
    };
    PipeToSelfRequest { adapted: Box::pin(mapped) }
  }

  /// Polls the future once now, hands a [`PipedRun`] to `schedule` for each
  /// later poll, and hands the adaptation of its result to `deliver` once it
  /// is ready.
  ///
  /// Before the first poll, `keep` is given the handle of the future, for
  /// the system that runs the runs to keep and release when it stops; it
  /// returns whether it kept it. Returns the handle when `keep` did not keep
  /// it, for the caller to release.
  ///
  /// Mirrors `future.onComplete(..)(ExecutionContext.parasitic)`, except
  /// that a wake never polls the future on the waker's stack: `schedule`
  /// must run the run on a later turn.
  ///
  /// A future that panics at a later poll does not unwind into the code that
  /// runs the run: `deliver` gets an adaptation that raises the panic, so the
  /// actor fails as it does when its function panics. A panic of the poll made
  /// here unwinds into the caller, which is that actor.
  pub fn pipe(
    self,
    schedule: impl Fn(PipedRun) + Send + Sync + 'static,
    deliver: impl FnOnce(PipedAdaptation<T>) + Send + 'static,
    keep: impl FnOnce(&PipeHandle) -> bool,
  ) -> Option<PipeHandle> {
    let adapted = self.adapted;
    let poller = PipePoller::new(Box::pin(PipedDelivery::polled_by_the_actor(adapted, deliver)), Box::new(schedule));
    let handle = PipeHandle::new(&poller);
    let kept = keep(&handle);
    poller.run();
    if kept {
      None
    } else {
      Some(handle)
    }
  }

  /// Pipes as [`Self::pipe`] does, except that a kept future is not polled
  /// on the current stack: its first poll is handed to `schedule`. A future
  /// `keep` declines is polled once here, as `pipe` polls it, and its handle
  /// is returned for the caller to release. The caller may be another actor,
  /// so `deliver` gets the panic of any poll.
  pub(crate) fn defer(
    self,
    schedule: impl Fn(PipedRun) + Send + Sync + 'static,
    deliver: impl FnOnce(PipedAdaptation<T>) + Send + 'static,
    keep: impl FnOnce(&PipeHandle) -> bool,
  ) -> Option<PipeHandle> {
    let adapted = self.adapted;
    let poller = PipePoller::new(Box::pin(PipedDelivery::polled_elsewhere(adapted, deliver)), Box::new(schedule));
    let handle = PipeHandle::new(&poller);
    if keep(&handle) {
      poller.hand_over();
      None
    } else {
      poller.run();
      Some(handle)
    }
  }
}
