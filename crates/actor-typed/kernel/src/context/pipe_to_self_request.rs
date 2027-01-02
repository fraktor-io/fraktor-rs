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
  any::Any,
  future::{poll_fn, Future},
  mem::forget,
  pin::{pin, Pin},
  task::Poll,
};

use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture;
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_port::{execution_host, PanicPayload};

use crate::context::PipedFailure;

#[cfg(test)]
#[path = "pipe_to_self_request_test.rs"]
mod tests;

/// The adaptation of a piped result, which the actor runs when it receives
/// it.
pub type PipedAdaptation<T> = Box<dyn FnOnce() -> T + Send>;

type ErasedOutcomeFuture = Pin<Box<dyn Future<Output = Box<dyn Any + Send>> + Send>>;
type ErasedOutcomeMapper<T> = Box<dyn FnOnce(Result<Box<dyn Any + Send>, ActorError>) -> T + Send>;

/// The future of an `ActorContext::pipe_to_self` call with its result
/// adapted, which keeps `ActorContext::pipe_to_self_erased` object-safe.
///
/// Mirrors the `AdaptMessage(value, mapResult)` that Pekko's `pipeToSelf`
/// sends when its future completes (`ActorContextImpl.scala:280-283`): the
/// future runs to its end on the actor's dispatcher, and its outcome is
/// paired with the unrun adapter function for the actor to run.
pub struct PipeToSelfRequest<T: 'static> {
  future: UserValue<ErasedOutcomeFuture>,
  map: UserValue<ErasedOutcomeMapper<T>>,
}

impl<T: 'static> PipeToSelfRequest<T> {
  /// Erases `future`, whose result `map_result` adapts. A panic of `future`,
  /// or a refusal by its dispatcher, is a failure too: `map_result` gets
  /// [`PipedFailure::Panicked`].
  ///
  /// # Panics
  ///
  /// Never panics in practice: the adaptation only checks that the outcome has the
  /// type that `future` was erased from, which always holds.
  pub fn new<V: Send + 'static, E: Send + 'static>(
    future: impl Future<Output = Result<V, E>> + Send + 'static,
    map_result: impl FnOnce(Result<V, PipedFailure<E>>) -> T + Send + 'static,
  ) -> Self {
    let erased = async move { Box::new(Self::outcome(future).await) as Box<dyn Any + Send> };
    let map = move |outcome: Result<Box<dyn Any + Send>, ActorError>| {
      let result = match outcome {
        | Ok(boxed) => *boxed
          .downcast::<Result<V, PipedFailure<E>>>()
          .expect("PipeToSelfRequest outcome matched its original future type"),
        | Err(failure) => Err(PipedFailure::Panicked(failure)),
      };
      map_result(result)
    };
    Self { future: UserValue::new(Box::pin(erased)), map: UserValue::new(Box::new(map)) }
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
    let (inner, map) = (self.map, UserValue::new(map));
    let adapt: ErasedOutcomeMapper<U> = Box::new(move |outcome| {
      // `map` stays a `UserValue` until `inner` has returned, because a panic of `inner` drops it.
      let adapted = inner.into_inner()(outcome);
      map.into_inner()(adapted)
    });
    PipeToSelfRequest { future: self.future, map: UserValue::new(adapt) }
  }

  /// Polls the future once on the caller, runs each later poll as an
  /// independent task on `dispatcher` via [`DetachedFuture`], and hands the
  /// unrun adaptation to `deliver` from the poll that finds the outcome.
  ///
  /// Mirrors `future.onComplete(value => self ! AdaptMessage(value, mapResult))(ExecutionContext.parasitic)`
  /// (`ActorContextImpl.scala:280-283`), using [`InlineTaskExecutor`] as the
  /// parasitic completion context so the poll that finishes the future (or the
  /// detour after a dispatcher refusal) sends the `AdaptMessage` directly.
  pub fn pipe_on(self, dispatcher: Arc<dyn TaskExecutor>, deliver: impl FnOnce(PipedAdaptation<T>) + Send + 'static) {
    let Self { future, map } = self;
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    DetachedFuture::start(future.into_inner(), dispatcher)
      .on_complete(move |outcome| deliver(Box::new(move || map.into_inner()(outcome))), inline);
  }

  /// Converts this request into a single future producing the unrun
  /// [`PipedAdaptation`], for custom or synchronous test contexts that drive
  /// polling themselves.
  pub fn into_future(self) -> Pin<Box<dyn Future<Output = PipedAdaptation<T>> + Send>> {
    let Self { future, map } = self;
    Box::pin(async move {
      let output = future.into_inner().await;
      Box::new(move || map.into_inner()(Ok(output))) as PipedAdaptation<T>
    })
  }
}
