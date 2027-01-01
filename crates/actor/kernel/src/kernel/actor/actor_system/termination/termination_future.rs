// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The future that completes when an actor system terminates.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

#[cfg(feature = "blocking-api")]
use core::time::Duration;

#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;

#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::{SignalWaker, TerminationWaitError, WaitDeadline, WaitDrivers};
use crate::kernel::actor::actor_system::termination::TerminationFailure;
use crate::kernel::actor::Terminated;
use crate::kernel::execution_host as kernel_execution_host;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_domain::actor_system::{PayloadVerdict, TerminationState};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "termination_future_test.rs"]
mod tests;

/// The values a [`TerminationFuture`] reads and the executor completes.
///
/// [`TerminationState`] decides what the end comes to, and which value stays
/// here. A completion keeps the first outcome, as Pekko's `Promise` does, and
/// hands out the wakers that were waiting so the caller can wake them
/// after the lock is released. What the slot does not keep it hands out as
/// well, because the lock must not be held while a value of the user drops.
pub(crate) struct TerminationSlot {
  state: TerminationState,
  /// The end of the system, once it has ended without a failed report.
  end: Option<Terminated>,
  /// What the last failed report of the end raised.
  failure: Option<TerminationFailure>,
  wakers: Vec<Waker>,
  driver_waker: Option<Waker>,
}

impl TerminationSlot {
  fn new() -> Self {
    Self { state: TerminationState::Pending, end: None, failure: None, wakers: Vec::new(), driver_waker: None }
  }

  fn outcome(&self) -> Option<Result<Terminated, TerminationFailure>> {
    match self.state {
      | TerminationState::Pending | TerminationState::Failing => None,
      | TerminationState::Completed => self.end.clone().map(Ok),
      | TerminationState::Failed => self.failure.clone().map(Err),
    }
  }

  fn fail(&mut self, failure: TerminationFailure) -> Option<TerminationFailure> {
    let (next, verdict) = self.state.report_failed();
    self.state = next;
    match verdict {
      | PayloadVerdict::Keep => self.failure.replace(failure),
      | PayloadVerdict::HandBack => Some(failure),
    }
  }

  fn complete(&mut self, end: Terminated) -> (Vec<Waker>, Option<Terminated>) {
    let (next, verdict) = self.state.complete();
    self.state = next;
    let unused = match verdict {
      | PayloadVerdict::Keep => self.end.replace(end),
      | PayloadVerdict::HandBack => Some(end),
    };
    // Nobody registers a waker after the end, so a second completion finds none.
    let mut wakers = mem::take(&mut self.wakers);
    if let Some(driver) = self.driver_waker.take() {
      wakers.push(driver);
    }
    (wakers, unused)
  }

  fn register(&mut self, waker: &Waker) -> Option<Result<Terminated, TerminationFailure>> {
    if let Some(outcome) = self.outcome() {
      return Some(outcome);
    }
    if !self.wakers.iter().any(|registered| registered.will_wake(waker)) {
      self.wakers.push(waker.clone());
    }
    None
  }

  fn register_driver(&mut self, cloned: Waker) -> (Option<Result<Terminated, TerminationFailure>>, Option<Waker>) {
    if let Some(outcome) = self.outcome() {
      return (Some(outcome), Some(cloned));
    }
    if self.driver_waker.as_ref().is_some_and(|registered| registered.will_wake(&cloned)) {
      return (None, Some(cloned));
    }
    let old = self.driver_waker.replace(cloned);
    (None, old)
  }

  fn clear_driver(&mut self) -> Option<Waker> {
    self.driver_waker.take()
  }
}

/// The end of an actor system, readable before and after it finishes.
///
/// Mirrors `ActorSystem.whenTerminated` (`ActorSystem.scala:710`), which is a
/// `Future[Terminated]` that completes with the root guardian when the system
/// ends (`ActorRefProvider.scala:464-468`). After a failure of the root guardian
/// it never completes: the failure breaks `causeOfTermination`, and the end that
/// follows is ignored (`:462`, `:483-491`). So a wait for the end of a system
/// may need a limit. When a log handler panics while it takes the report of a
/// failed termination callback, or of a scheduler that failed to stop, the
/// system ends and this future fails with that panic, a [`TerminationFailure`]
/// (`:1335-1363`, `AbstractDispatcher.scala:220-224`).
///
/// The value is a handle into shared state, so a copy taken
/// before the system ends observes the outcome afterwards, and the call to take
/// it never borrows the executor.
///
/// [`result`](Self::result) reads the outcome without waiting. The `Future`
/// implementation lets a caller await it. A build on the standard library
/// also offers a blocking wait, `await_result`.
///
/// It also keeps the contexts whose blocking waits may drive the system
/// (`ActorSystem::attach_wait_driver`), since every wait on the system can
/// reach it.
#[derive(Clone)]
pub struct TerminationFuture {
  slot: Arc<LockCell<TerminationSlot>>,
  #[cfg(feature = "blocking-api")]
  wait_drivers: Arc<WaitDrivers>,
}

impl TerminationFuture {
  pub(crate) fn new() -> Self {
    Self {
      slot: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "TerminationFuture::slot", TerminationSlot::new())),
      #[cfg(feature = "blocking-api")]
      wait_drivers: Arc::new(WaitDrivers::new()),
    }
  }

  /// Returns whether the system has terminated.
  pub fn is_completed(&self) -> bool {
    self.slot.with(|slot| slot.state.has_ended())
  }

  /// Returns the outcome once the system has terminated, or `None` before.
  ///
  /// The end answers with the root guardian's [`Terminated`]. A failure of
  /// `/user` or `/system` still ends the system normally, as the original's root
  /// guardian strategy stops it without a failure of its own. After a failure of
  /// the root guardian itself the answer stays `None`.
  ///
  /// The end is an `Err` when a log handler panicked at the report of a
  /// termination callback, or of the scheduler that stops behind the callbacks.
  pub fn result(&self) -> Option<Result<Terminated, TerminationFailure>> {
    self.slot.with(|slot| slot.outcome())
  }

  /// Lets the end that comes fail with what a log handler raised.
  ///
  /// The last call decides: each `andThen` hands on the failure of the one
  /// before it unless its own report fails (`ActorSystem.scala:1351`). Once the
  /// system has ended, the call changes nothing.
  pub(crate) fn fail(&self, failure: TerminationFailure) {
    let unused = self.slot.with(|slot| slot.fail(failure));
    drop(unused);
  }

  /// Records that the system has ended and returns the wakers to wake.
  ///
  /// The outcome is `end`, unless a report of the end has [failed](Self::fail).
  /// Idempotent: a second call keeps the outcome recorded first.
  pub(crate) fn complete(&self, end: Terminated) -> Vec<Waker> {
    let (wakers, unused) = self.slot.with(|slot| slot.complete(end));
    drop(unused);
    wakers
  }

  /// Registers a single replaceable, unregisterable waker for the attached
  /// `SystemDriver::poll_end`, cloning and dropping wakers outside the slot lock.
  pub(crate) fn register_driver_waker(&self, waker: &Waker) -> Option<Result<Terminated, TerminationFailure>> {
    let cloned = waker.clone();
    let (outcome, to_drop) = self.slot.with(|slot| slot.register_driver(cloned));
    drop(to_drop);
    outcome
  }

  /// Removes any waker registered via [`register_driver_waker`](Self::register_driver_waker)
  /// and drops it outside the slot lock, absorbing any unwind so caller cleanup
  /// and detachment still run.
  pub(crate) fn clear_driver_waker(&self) {
    if let Some(old) = self.slot.with(TerminationSlot::clear_driver) {
      kernel_execution_host::ignore_unwind(|| drop(old));
    }
  }

  /// Returns the contexts whose blocking waits may drive the system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> &Arc<WaitDrivers> {
    &self.wait_drivers
  }
}

#[cfg(feature = "blocking-api")]
impl TerminationFuture {
  /// Waits at most `max` for the system to terminate and returns its outcome.
  ///
  /// # Panics
  ///
  /// Panics when the wait limit elapses before the system terminates, as
  /// `AskFuture::await_result` does. After a failure of the root guardian the
  /// system never terminates. Panics as well when the end of the system failed,
  /// as `Await.result` throws the failure.
  pub fn await_result(&self, max: Duration) -> Terminated {
    match self.try_await_result(max) {
      | Ok(outcome) => outcome,
      | Err(TerminationWaitError::WaitTimedOut) => {
        panic!("timeout ({max:?}) while waiting for the actor system to terminate")
      },
      | Err(TerminationWaitError::Failed(failure)) => panic!("the actor system terminated with a failure: {failure}"),
    }
  }

  /// Waits at most `max` for the system to terminate.
  ///
  /// Returns `Err(TerminationWaitError::WaitTimedOut)` when the wait limit
  /// elapses first, as it always does after a failure of the root guardian.
  /// Otherwise the system's outcome is returned.
  ///
  /// When the calling context was attached with
  /// `ActorSystem::attach_wait_driver`, the wait drives the system the way
  /// `AskFuture::try_await_result` does, so a single threaded test can end its
  /// own system. Otherwise it only sleeps until the future is woken, so
  /// another context has to end the system. The limit is measured on the
  /// execution host's wait clock.
  ///
  /// # Errors
  ///
  /// Returns [`TerminationWaitError::WaitTimedOut`] when `max` elapses before
  /// the system has terminated, and [`TerminationWaitError::Failed`] when the
  /// end of the system failed.
  pub fn try_await_result(&self, max: Duration) -> Result<Terminated, TerminationWaitError> {
    let deadline = WaitDeadline::after(max);
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    let mut context = Context::from_waker(&waker);
    let mut future = self.clone();
    loop {
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return outcome.map_err(TerminationWaitError::Failed);
      }
      if deadline.passed() {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      // The poll above registered this wait's waker, so a completion the
      // drive reaches wakes this wait after `drive_until` returns.
      self.wait_drivers.drive_until(deadline, || self.is_completed());
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return outcome.map_err(TerminationWaitError::Failed);
      }
      if deadline.passed() {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      deadline.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX);
    }
  }
}

impl Future for TerminationFuture {
  type Output = Result<Terminated, TerminationFailure>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    match self.slot.with(|slot| slot.register(context.waker())) {
      | Some(outcome) => Poll::Ready(outcome),
      | None => Poll::Pending,
    }
  }
}

impl fmt::Debug for TerminationFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("TerminationFuture").field("completed", &self.is_completed()).finish()
  }
}
