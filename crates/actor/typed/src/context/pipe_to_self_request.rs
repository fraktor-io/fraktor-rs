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
use core::{
  future::{poll_fn, Future},
  mem::forget,
  pin::{pin, Pin},
  task::Poll,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::{execution_host, PanicPayload};

use crate::{
  context::{PipeHandle, PipedFailure, PipedRun},
  internal::context::PipePoller,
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
  /// Erases `future`, whose result `map_result` adapts. A panic of `future`
  /// is a result too: `map_result` gets [`PipedFailure::Panicked`].
  pub fn new<V: Send + 'static, E: Send + 'static>(
    future: impl Future<Output = Result<V, E>> + Send + 'static,
    map_result: impl FnOnce(Result<V, PipedFailure<E>>) -> T + Send + 'static,
  ) -> Self {
    let adapted = async move {
      let result = Self::outcome(future).await;
      Box::new(move || map_result(result)) as PipedAdaptation<T>
    };
    Self { adapted: Box::pin(adapted) }
  }

  /// The result of `future`, whose panic is a failure, as a body that throws
  /// is for Pekko's `Future`.
  ///
  /// The future is dropped here, where its panic is caught: one that unwound
  /// into the poller would take the result with it. A value that the future
  /// gave before its drop panicked is lost, and is dropped the same way.
  async fn outcome<V, E>(future: impl Future<Output = Result<V, E>>) -> Result<V, PipedFailure<E>> {
    let mut slot = pin!(Some(future));
    poll_fn(move |context| {
      let mut polled = Poll::Pending;
      let caught = execution_host().catch(&mut || {
        if let Some(future) = slot.as_mut().as_pin_mut() {
          polled = future.poll(context);
        }
        if polled.is_ready() {
          slot.set(None);
        }
      });
      let Err(payload) = caught else {
        return polled.map_err(PipedFailure::Failed);
      };
      let mut lost = Some(polled);
      for second in [execution_host().catch(&mut || slot.set(None)), execution_host().catch(&mut || drop(lost.take()))]
      {
        if let Err(second) = second {
          Self::discard(second);
        }
      }
      Poll::Ready(Err(PipedFailure::Panicked(ActorError::from_panic_payload(payload))))
    })
    .await
  }

  /// Drops the payload of a panic that nothing gets. A drop of it that panics
  /// does not unwind, and its own payload is leaked, as its drop may panic
  /// as well.
  fn discard(payload: PanicPayload) {
    let mut payload = Some(payload);
    if let Err(dropped) = execution_host().catch(&mut || drop(payload.take())) {
      forget(dropped);
    }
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
  pub fn pipe(
    self,
    schedule: impl Fn(PipedRun) + Send + Sync + 'static,
    deliver: impl FnOnce(PipedAdaptation<T>) + Send + 'static,
    keep: impl FnOnce(&PipeHandle) -> bool,
  ) -> Option<PipeHandle> {
    let adapted = self.adapted;
    let poller = PipePoller::new(Box::pin(async move { deliver(adapted.await) }), Box::new(schedule));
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
  /// is returned for the caller to release.
  pub(crate) fn defer(
    self,
    schedule: impl Fn(PipedRun) + Send + Sync + 'static,
    deliver: impl FnOnce(PipedAdaptation<T>) + Send + 'static,
    keep: impl FnOnce(&PipeHandle) -> bool,
  ) -> Option<PipeHandle> {
    let adapted = self.adapted;
    let poller = PipePoller::new(Box::pin(async move { deliver(adapted.await) }), Box::new(schedule));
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
