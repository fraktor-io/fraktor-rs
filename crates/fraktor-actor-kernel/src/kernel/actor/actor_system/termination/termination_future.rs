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
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

#[cfg(feature = "blocking-api")]
use core::time::Duration;

#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;

use super::termination_failure::TerminationFailure;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::{SignalWaker, TerminationWaitError, WaitDeadline, WaitDrivers};
use crate::kernel::actor::Terminated;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "termination_future_test.rs"]
mod tests;

/// The outcome a terminated system reports: its root guardian, or the
/// failure that ended it.
use core::mem;
pub(crate) type TerminationOutcome = Result<Terminated, TerminationFailure>;

/// The state a [`TerminationFuture`] reads and the executor completes.
///
/// A completion keeps the first outcome, as Pekko's `Promise` does, and
/// hands out the wakers that were waiting so the caller can wake them
/// after the lock is released.
pub(crate) struct TerminationSlot {
  outcome: Option<TerminationOutcome>,
  wakers: Vec<Waker>,
}

impl TerminationSlot {
  fn new() -> Self {
    Self { outcome: None, wakers: Vec::new() }
  }

  fn outcome(&self) -> Option<TerminationOutcome> {
    self.outcome.clone()
  }

  fn complete(&mut self, outcome: TerminationOutcome) -> Vec<Waker> {
    if self.outcome.is_some() {
      return Vec::new();
    }
    self.outcome = Some(outcome);
    mem::take(&mut self.wakers)
  }

  fn register(&mut self, waker: &Waker) -> Option<TerminationOutcome> {
    if let Some(outcome) = &self.outcome {
      return Some(outcome.clone());
    }
    if !self.wakers.iter().any(|registered| registered.will_wake(waker)) {
      self.wakers.push(waker.clone());
    }
    None
  }
}

/// The end of an actor system, readable before and after it finishes.
///
/// Mirrors `ActorSystem.whenTerminated` (`ActorSystem.scala:710`), which is a
/// `Future[Terminated]` that completes with the root guardian when the system
/// ends and fails with the reason that ended it when its root guardian fails
/// (`ActorRefProvider.scala:464-468` and `:483-488`). The value is a handle into
/// shared state, so a copy taken before the system ends observes the outcome
/// afterwards, and the call to take it never borrows the executor.
///
/// [`result`](Self::result) reads the outcome without waiting. The `Future`
/// implementation lets a caller await it. A build on the standard library
/// also offers a blocking wait, [`await_result`](Self::await_result).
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
    self.slot.with(|slot| slot.outcome.is_some())
  }

  /// Returns the outcome once the system has terminated, or `None` before.
  ///
  /// A normal end answers `Ok` with the root guardian's [`Terminated`], and
  /// a root guardian failure answers `Err` with its [`TerminationFailure`].
  /// A failure of `/user` or `/system` still ends the system normally, as the
  /// original's root guardian strategy stops it without a failure of its own.
  pub fn result(&self) -> Option<TerminationOutcome> {
    self.slot.with(|slot| slot.outcome())
  }

  /// Records that the system has ended and returns the wakers to wake.
  ///
  /// Idempotent: a second call keeps the outcome recorded first, so a
  /// failure reported before a later `terminate` is never overwritten.
  pub(crate) fn complete(&self, outcome: TerminationOutcome) -> Vec<Waker> {
    self.slot.with(|slot| slot.complete(outcome))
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
  /// `AskFuture::await_result` does. A system that ended because its root
  /// guardian failed answers `Err(TerminationFailure)` instead.
  pub fn await_result(&self, max: Duration) -> Result<Terminated, TerminationFailure> {
    match self.try_await_result(max) {
      | Ok(outcome) => outcome,
      | Err(TerminationWaitError::WaitTimedOut) => {
        panic!("timeout ({max:?}) while waiting for the actor system to terminate")
      },
    }
  }

  /// Waits at most `max` for the system to terminate.
  ///
  /// Returns `Err(TerminationWaitError::WaitTimedOut)` when the wait limit
  /// elapses first. Otherwise the system's outcome is returned: a normal end
  /// as `Ok(Terminated)` and a root guardian failure as
  /// `Err(TerminationFailure)`.
  ///
  /// When the calling context was attached with
  /// `ActorSystem::attach_wait_driver`, the wait drives the system the way
  /// `AskFuture::try_await_result` does, so a single threaded test can end its
  /// own system. Otherwise it only sleeps until the future is woken, so
  /// another context has to end the system. The limit is measured on the
  /// execution host's wait clock.
  pub fn try_await_result(
    &self,
    max: Duration,
  ) -> Result<Result<Terminated, TerminationFailure>, TerminationWaitError> {
    let deadline = WaitDeadline::after(max);
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    let mut context = Context::from_waker(&waker);
    let mut future = self.clone();
    loop {
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return Ok(outcome);
      }
      if deadline.passed() {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      // The poll above registered this wait's waker, so a completion the
      // drive reaches wakes this wait after `drive_until` returns.
      self.wait_drivers.drive_until(deadline, || self.is_completed());
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return Ok(outcome);
      }
      if deadline.passed() {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      deadline.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX);
    }
  }
}

impl Future for TerminationFuture {
  type Output = TerminationOutcome;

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
