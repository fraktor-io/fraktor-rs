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

//! A call running through a circuit breaker.

use alloc::boxed::Box;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_domain::pattern::CircuitBreakerPhase;

use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::pattern::circuit_breaker::{
  error::{CircuitBreakerError, CircuitBreakerRefusal},
  settlement_report::settle_reported,
  CallSettlement, CircuitBreakerShared,
};
use crate::kernel::routing::TimeoutError;
use crate::kernel::sync::Arc;

type Body<T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send>>;

/// The judgment of `defineFailureFn`: whether an outcome counts as a failure,
/// or why it could not tell.
pub(crate) type DefineFailureFn<T, E> =
  dyn Fn(&CircuitBreakerShared, &Result<T, CircuitBreakerError<E>>) -> Result<bool, ActorError> + Send + Sync;

type DefineFailure<T, E> = Arc<DefineFailureFn<T, E>>;

/// The context of the callbacks of a timed call, which has no log: what fails
/// there goes to the standard error (`CircuitBreaker.scala:828-853`).
const PARASITIC: InlineTaskExecutor = InlineTaskExecutor::new();

/// The message of the breaker's `timeoutEx` (`CircuitBreaker.scala:727`).
const CALL_TIMEOUT_MESSAGE: &str = "Circuit Breaker Timed out.";

fn call_timeout_error() -> TimeoutError {
  TimeoutError::new(CALL_TIMEOUT_MESSAGE)
}

struct CallTimer<T, E> {
  settlement: Arc<CallSettlement>,
  cancellable: Arc<dyn Cancellable>,
  define_failure: DefineFailure<T, E>,
  ignores_failure: fn(&CircuitBreakerShared, &CircuitBreakerError<E>) -> bool,
}

/// One admitted call: where it runs through, when it started, and its call
/// timer (none for a zero call timeout).
struct Attempt<T, E> {
  breaker: Arc<CircuitBreakerShared>,
  origin: CircuitBreakerPhase,
  start: Duration,
  timer: Option<CallTimer<T, E>>,
}

struct RunningCall<T, E> {
  attempt: Attempt<T, E>,
  body: Body<T, E>,
}

enum CallState<T, E> {
  /// The call ended while it was made: the breaker or the scheduler refused
  /// it, or the body failed before it had a future.
  Ended(Result<T, CircuitBreakerError<E>>),
  Running(RunningCall<T, E>),
  Finished,
}

/// The future of a call made through a
/// [`CircuitBreaker`](super::CircuitBreaker).
///
/// The breaker admits the call, arms its call timer and creates the body's
/// future when the call is made, as Pekko's `withCircuitBreaker` does; polling
/// drives the body. A body that fails before it has a future ends the call,
/// counted, when the call is made. The call ends once, with the body's outcome
/// or with the call timeout, whichever comes first. Dropping the future before
/// it ends leaves its call timer armed, so the breaker still counts the call as
/// timed out, and lets go of the waker its last poll left. With a zero call
/// timeout there is no timer, and a dropped call is
/// never counted: a dropped half-open probe keeps the probe taken, as a Pekko
/// future that never completes does. When the scheduler refuses the call
/// timer, the body is never created and the call ends with
/// [`CircuitBreakerError::Unscheduled`].
#[must_use = "a call starts when it is made; its outcome is returned only when polled"]
pub struct CircuitBreakerCall<T, E> {
  state: CallState<T, E>,
}

impl<T, E> CircuitBreakerCall<T, E>
where
  T: Send + 'static,
  E: Send + 'static,
{
  pub(crate) fn refused(refused: CircuitBreakerError<E>) -> Self {
    Self { state: CallState::Ended(Err(refused)) }
  }

  /// Runs `body` through the breaker in `origin` (Pekko's `callThrough`,
  /// `CircuitBreaker.scala:804-857`).
  pub(crate) fn through<F>(
    breaker: &Arc<CircuitBreakerShared>,
    origin: CircuitBreakerPhase,
    body: impl FnOnce() -> Result<F, E>,
    define_failure: DefineFailure<T, E>,
  ) -> Self
  where
    F: Future<Output = Result<T, E>> + Send + 'static,
  {
    let attempt = match Attempt::begin(breaker, origin, define_failure) {
      | Ok(attempt) => attempt,
      | Err(error) => return Self { state: CallState::Ended(Err(CircuitBreakerError::Unscheduled(error))) },
    };
    let state = match materialize(body) {
      | Ok(body) => CallState::Running(RunningCall { attempt, body: Box::pin(body) }),
      | Err(error) => CallState::Ended(attempt.complete(Err(error))),
    };
    Self { state }
  }
}

/// Runs `body` and makes a panic in it a failure of the call, as Pekko's
/// `materialize` makes an exception a failed future
/// (`CircuitBreaker.scala:806-808`).
fn materialize<R, E>(body: impl FnOnce() -> Result<R, E>) -> Result<R, CircuitBreakerError<E>> {
  match catch_unwind(body) {
    | Ok(result) => result.map_err(CircuitBreakerError::Failed),
    | Err(payload) => Err(CircuitBreakerError::Panicked(ActorError::from_panic_payload(payload))),
  }
}

/// Nothing in a call is pinned in place: the body has its own box.
impl<T, E> Unpin for CircuitBreakerCall<T, E> {}

/// Runs `body` on the calling thread through the breaker in `origin`, with
/// its call timer armed while it runs (Pekko's `withSyncCircuitBreaker`,
/// `CircuitBreaker.scala:399-408`).
pub(crate) fn run_sync<T, E>(
  breaker: &Arc<CircuitBreakerShared>,
  origin: CircuitBreakerPhase,
  body: impl FnOnce() -> Result<T, E>,
  define_failure: DefineFailure<T, E>,
) -> Result<T, CircuitBreakerError<E>>
where
  T: 'static,
  E: 'static,
{
  let attempt = Attempt::begin(breaker, origin, define_failure).map_err(CircuitBreakerError::Unscheduled)?;
  attempt.complete(materialize(body))
}

impl<T: 'static, E: 'static> Attempt<T, E> {
  fn begin(
    breaker: &Arc<CircuitBreakerShared>,
    origin: CircuitBreakerPhase,
    define_failure: DefineFailure<T, E>,
  ) -> Result<Self, ScheduleError> {
    let start = breaker.now();
    let timer = if breaker.settings().call_timeout().is_zero() {
      None
    } else {
      Some(Self::arm_timer(breaker, origin, start, define_failure)?)
    };
    Ok(Self { breaker: Arc::clone(breaker), origin, start, timer })
  }

  fn arm_timer(
    breaker: &Arc<CircuitBreakerShared>,
    origin: CircuitBreakerPhase,
    start: Duration,
    define_failure: DefineFailure<T, E>,
  ) -> Result<CallTimer<T, E>, ScheduleError> {
    let settlement = Arc::new(CallSettlement::new());
    let task = FnSchedulerTask::new({
      let settlement = Arc::clone(&settlement);
      let define_failure = Arc::clone(&define_failure);
      let breaker = Arc::downgrade(breaker);
      move || {
        if !settlement.settle_by_timeout() {
          return;
        }
        // A call that still waits holds the breaker, so a breaker that is
        // gone leaves no poll to wake.
        let Some(breaker) = breaker.upgrade() else {
          return;
        };
        let timed_out: Result<T, CircuitBreakerError<E>> = Err(CircuitBreakerError::Timeout(call_timeout_error()));
        settle_judged(&breaker, origin, start, &*define_failure, &timed_out);
        // The caller's future completes before the timeout listeners run, as
        // Pekko's `tryFailure` completes it before
        // `notifyCallTimeoutListeners` (`CircuitBreaker.scala:837-840`).
        settle_reported(&PARASITIC, || {
          if let Some(waker) = settlement.take_waker() {
            waker.wake();
          }
        });
        settle_reported(&PARASITIC, || breaker.notify_call_timeout(start).map_err(CircuitBreakerRefusal::into_cause));
      }
    });
    let parasitic: Arc<dyn TaskExecutor> = Arc::from(Box::new(PARASITIC) as Box<dyn TaskExecutor>);
    let cancellable = breaker.schedule_call_timeout(Box::new(task) as Box<dyn SchedulerTask>, parasitic)?;
    Ok(CallTimer { settlement, cancellable, define_failure, ignores_failure: CircuitBreakerShared::ignores_failure })
  }
}

impl<T, E> Attempt<T, E> {
  fn timed_out(&self) -> bool {
    self.timer.as_ref().is_some_and(|timer| timer.settlement.timed_out())
  }

  /// Keeps `waker` for the call timer. Returns `false` when the timer ended the call.
  fn wait(&self, waker: &Waker) -> bool {
    self.timer.as_ref().is_none_or(|timer| timer.settlement.wait(waker))
  }

  /// Ends the call with the body's `result`, unless its call timer ended it first.
  fn complete(&self, result: Result<T, CircuitBreakerError<E>>) -> Result<T, CircuitBreakerError<E>> {
    let Some(timer) = self.timer.as_ref() else {
      settle_reported(&*self.breaker.executor(), || {
        let settled = if result.is_ok() {
          count_success(&self.breaker, self.origin, self.start)
        } else {
          let notified = self.breaker.notify_call_failure(self.start);
          notified.and_then(|()| CircuitBreakerShared::call_failed(&self.breaker, self.origin))
        };
        settled.map_err(CircuitBreakerRefusal::into_cause)
      });
      return result;
    };
    if !timer.settlement.settle_by_body() {
      return Err(CircuitBreakerError::Timeout(call_timeout_error()));
    }
    timer.cancellable.cancel();
    settle_judged(&self.breaker, self.origin, self.start, &*timer.define_failure, &result);
    if result.as_ref().err().is_some_and(|error| !(timer.ignores_failure)(&self.breaker, error)) {
      settle_reported(&PARASITIC, || {
        self.breaker.notify_call_failure(self.start).map_err(CircuitBreakerRefusal::into_cause)
      });
    }
    result
  }
}

impl<T, E> Drop for Attempt<T, E> {
  /// Lets go of the waker a dropped call left for its call timer, which
  /// stays armed to count the call as timed out.
  fn drop(&mut self) {
    if let Some(timer) = self.timer.as_ref() {
      drop(timer.settlement.take_waker());
    }
  }
}

/// The success listeners come first, and one that the executor does not take
/// keeps the success from being counted (`CircuitBreaker.scala:815-817`,
/// `:831-833`).
fn count_success(
  breaker: &Arc<CircuitBreakerShared>,
  origin: CircuitBreakerPhase,
  start: Duration,
) -> Result<(), CircuitBreakerRefusal> {
  breaker.notify_call_success(start)?;
  CircuitBreakerShared::call_succeeded(breaker, origin)
}

/// Pekko's completion callback of a timed call (`CircuitBreaker.scala:828-834`):
/// judges `result` with `define_failure` and counts it in `origin`, reporting
/// a judgment that fails, which counts neither way, or a panic in what
/// counting it runs (an inline listener) as [`settle_reported`] does.
fn settle_judged<T, E>(
  breaker: &Arc<CircuitBreakerShared>,
  origin: CircuitBreakerPhase,
  start: Duration,
  define_failure: &DefineFailureFn<T, E>,
  result: &Result<T, CircuitBreakerError<E>>,
) {
  settle_reported(&PARASITIC, || {
    let counted = if define_failure(breaker, result)? {
      CircuitBreakerShared::call_failed(breaker, origin)
    } else {
      count_success(breaker, origin, start)
    };
    counted.map_err(CircuitBreakerRefusal::into_cause)
  });
}

impl<T, E> RunningCall<T, E> {
  fn poll(&mut self, context: &mut Context<'_>) -> Poll<Result<T, CircuitBreakerError<E>>> {
    if self.attempt.timed_out() {
      return Poll::Ready(Err(CircuitBreakerError::Timeout(call_timeout_error())));
    }
    let polled = materialize(|| match self.body.as_mut().poll(context) {
      | Poll::Ready(result) => result.map(Poll::Ready),
      | Poll::Pending => Ok(Poll::Pending),
    });
    let result = match polled {
      | Ok(Poll::Ready(value)) => Ok(value),
      | Err(error) => Err(error),
      | Ok(Poll::Pending) if self.attempt.wait(context.waker()) => return Poll::Pending,
      | Ok(Poll::Pending) => return Poll::Ready(Err(CircuitBreakerError::Timeout(call_timeout_error()))),
    };
    Poll::Ready(self.attempt.complete(result))
  }
}

impl<T, E> Future for CircuitBreakerCall<T, E> {
  type Output = Result<T, CircuitBreakerError<E>>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match mem::replace(&mut this.state, CallState::Finished) {
      | CallState::Ended(result) => Poll::Ready(result),
      | CallState::Running(mut call) => {
        let poll = call.poll(context);
        if poll.is_pending() {
          this.state = CallState::Running(call);
        }
        poll
      },
      | CallState::Finished => panic!("CircuitBreakerCall polled after it ended"),
    }
  }
}
