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

//! Calls of a journal plugin, which run to their end on a dispatcher.

mod call_timer;
mod plugin_call;

use alloc::{boxed::Box, format};
use core::{
  future::{poll_fn, Future},
  pin::{pin, Pin},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{ScheduleError, Scheduler, TaskExecutor},
    supervision::ActorError,
  },
  drop_one_by_one::DropOneByOne,
  pattern::{
    circuit_breaker::{error::CircuitBreakerError, CircuitBreaker},
    detached::DetachedFuture,
  },
  routing::TimeoutError,
  sync::Arc,
  UserValue,
};

use fraktor_persistence_port::PortFuture;

use crate::extension::termination_drain::AcceptedCallGuard;
use call_timer::CallTimer;
use plugin_call::PluginCall;

#[cfg(test)]
#[path = "call_test.rs"]
mod tests;

type Outcome<T> = Result<T, ActorError>;

/// Starts `call` in the turn of the caller. It ends also when nobody waits for it
/// any more, as the `Future` of a Pekko plugin does. The detached storage
/// future owns the admission because the timed response can end first.
pub(super) fn start<T: Send + 'static>(
  guard: Arc<AcceptedCallGuard>,
  call: impl PortFuture<Output = Outcome<T>> + 'static,
  dispatcher: Arc<dyn TaskExecutor>,
) -> impl Future<Output = Outcome<T>> + Send + 'static {
  let started = DetachedFuture::start(PluginCall::new(guard, call), dispatcher);
  async move { started.await? }
}

/// Runs `call` through `breaker`. A breaker that is open does not start it.
pub(crate) fn protected<T: Send + 'static>(
  guard: Arc<AcceptedCallGuard>,
  breaker: &CircuitBreaker,
  dispatcher: Arc<dyn TaskExecutor>,
  call: impl PortFuture<Output = Outcome<T>> + 'static,
) -> impl Future<Output = Outcome<T>> + Send + 'static {
  let protected = breaker.call_with_circuit_breaker(|| Ok(start(guard, call, dispatcher)));
  async move { protected.await.map_err(CircuitBreakerError::into_actor_error) }
}

/// Runs `call` past the breaker, but gives it up after `limit`, so that a write
/// without an end does not hold back the responses to later ones
/// (`AsyncWriteJournal.scala:80-99`). A call that ends at once has no timer.
pub(super) fn unprotected<T: Send + 'static>(
  guard: Arc<AcceptedCallGuard>,
  limit: Duration,
  scheduler: Arc<dyn Scheduler>,
  dispatcher: Arc<dyn TaskExecutor>,
  call: impl PortFuture<Output = Outcome<T>> + 'static,
) -> impl Future<Output = Outcome<T>> + Send + 'static {
  let started = start(guard, call, Arc::clone(&dispatcher));
  async move {
    let mut started = pin!(started);
    let mut timer = None;
    poll_fn(move |context| {
      if let Poll::Ready(outcome) = started.as_mut().poll(context) {
        return Poll::Ready(outcome);
      }
      if timer.is_none() {
        match CallTimer::start(limit, &*scheduler, Arc::clone(&dispatcher)) {
          | Ok(started) => timer = Some(started),
          | Err(refusal) => return Poll::Ready(Err(refusal.into())),
        }
      }
      if timer.as_ref().is_some_and(|timer| timer.has_ended(context.waker())) {
        let message = format!("Journal write bypassing the circuit breaker timed out after [{limit:?}]");
        return Poll::Ready(Err(TimeoutError::new(message).into()));
      }
      Poll::Pending
    })
    .await
  }
}

/// Ends after `duration` on the clock of `scheduler` (`InmemJournal.scala:103-104`).
pub(super) async fn pause(
  duration: Duration,
  scheduler: Arc<dyn Scheduler>,
  dispatcher: Arc<dyn TaskExecutor>,
) -> Result<(), ScheduleError> {
  let timer = CallTimer::start(duration, &*scheduler, dispatcher)?;
  poll_fn(|context| if timer.has_ended(context.waker()) { Poll::Ready(()) } else { Poll::Pending }).await;
  Ok(())
}

/// Lets `call` go on until it has to wait, and then has `dispatcher` run
/// `complete` with its outcome, also when it is there at once. In Pekko
/// `onComplete` hands its callback to `context.dispatcher` in the same way.
pub(crate) fn complete_on<T: Send + 'static>(
  dispatcher: Arc<dyn TaskExecutor>,
  call: impl Future<Output = Outcome<T>> + Send + 'static,
  complete: impl FnOnce(Outcome<T>) + Send + 'static,
) {
  // A dispatcher that drops the completion lets go of all three at once.
  let complete = UserValue::new(complete);
  let call: Pin<Box<dyn Future<Output = Outcome<T>> + Send>> = Box::pin(call);
  let mut call = DropOneByOne(Some(call));
  let mut go_on = move |context: &mut Context<'_>| match call.as_mut() {
    | Some(call) => call.as_mut().poll(context),
    | None => Poll::Pending,
  };
  let begun = UserValue::new(go_on(&mut Context::from_waker(Waker::noop())));
  let completion = async move {
    next_turn().await;
    let outcome = match begun.into_inner() {
      | Poll::Ready(outcome) => outcome,
      | Poll::Pending => poll_fn(go_on).await,
    };
    complete.into_inner()(outcome);
  };
  drop(DetachedFuture::start(completion, dispatcher));
}

/// Goes on in the next poll, which it asks for.
pub(super) fn next_turn() -> impl Future<Output = ()> + Send {
  let mut polled = false;
  poll_fn(move |context| {
    if polled {
      return Poll::Ready(());
    }
    polled = true;
    context.waker().wake_by_ref();
    Poll::Pending
  })
}
