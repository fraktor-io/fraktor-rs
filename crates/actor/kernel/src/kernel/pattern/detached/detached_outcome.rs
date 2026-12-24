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

//! What a detached future ended with, on its way to the one that waits.

use core::mem;
use core::task::{Poll, Waker};

use fraktor_actor_port::sync::LockFactory;

use super::outcome_callback::OutcomeCallback;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::sync::{LockCell, SpinLockFactory};

#[cfg(test)]
#[path = "detached_outcome_test.rs"]
mod tests;

/// The one that waits for the outcome.
enum Waiter<T> {
  /// A task that asks again when it is woken.
  Task(Waker),
  Callback(OutcomeCallback<T>),
}

enum OutcomeState<T> {
  Running(Option<Waiter<T>>),
  Ended(Result<T, ActorError>),
  Taken,
  /// One side has gone: the work without an outcome, or the one that waited.
  Closed,
}

/// The place where a detached future leaves its outcome, and where the one that
/// waits leaves its waker or its callback. It holds nothing of the work.
///
/// Wakers, callbacks and outcomes are code of the caller. They are cloned, called and
/// dropped outside the lock.
pub(super) struct DetachedOutcome<T> {
  state: LockCell<OutcomeState<T>>,
}

impl<T: Send + 'static> DetachedOutcome<T> {
  /// Hands `outcome` to the callback that waits for it. Otherwise keeps it, and wakes
  /// the task that waits. When that one has gone, `outcome` is dropped: it may own what
  /// holds a waker of the work, and so this outcome.
  pub(super) fn complete(&self, outcome: Result<T, ActorError>) {
    let mut outcome = Some(outcome);
    let waiter = self.state.with(|state| {
      let OutcomeState::Running(waiter) = state else {
        return None;
      };
      let waiter = waiter.take();
      let called = matches!(waiter, Some(Waiter::Callback(_)));
      let kept = if called { None } else { outcome.take() };
      *state = kept.map_or(OutcomeState::Taken, OutcomeState::Ended);
      waiter
    });
    match (waiter, outcome) {
      | (Some(Waiter::Callback(callback)), Some(outcome)) => callback.submit(outcome),
      | (Some(Waiter::Task(waker)), _) => waker.wake(),
      // Nobody is left to see a failure of that drop.
      | (_, left) => ignore_unwind(|| drop(left)),
    }
  }

  /// Hands the outcome to `callback`, now or when there is one.
  ///
  /// # Panics
  ///
  /// Panics when the outcome was taken before.
  pub(super) fn call(&self, callback: OutcomeCallback<T>) {
    let mut waiter = Some(Waiter::Callback(callback));
    match (self.wait(&mut waiter), waiter) {
      | (OutcomeState::Ended(outcome), Some(Waiter::Callback(callback))) => callback.submit(outcome),
      | (OutcomeState::Taken, _) => panic!("DetachedFuture got a callback after it ended"),
      | _ => {},
    }
  }
}

impl<T> DetachedOutcome<T> {
  /// The outcome of work that still runs.
  pub(super) fn new() -> Self {
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "DetachedOutcome::state", OutcomeState::Running(None)) }
  }

  /// Lets go of the one that waits, for work that goes without an outcome. That one
  /// never ends, as with a Pekko promise that nobody completes, and what its waker
  /// holds may be what holds this outcome.
  pub(super) fn abandon(&self) {
    let waiter = self.state.with(|state| {
      let OutcomeState::Running(waiter) = state else {
        return None;
      };
      let waiter = waiter.take();
      *state = OutcomeState::Closed;
      waiter
    });
    drop(waiter);
  }

  /// Takes the outcome, or keeps `waker` until there is one.
  ///
  /// # Panics
  ///
  /// Panics when the outcome was taken before.
  pub(super) fn poll(&self, waker: &Waker) -> Poll<Result<T, ActorError>> {
    match self.wait(&mut Some(Waiter::Task(waker.clone()))) {
      | OutcomeState::Running(_) | OutcomeState::Closed => Poll::Pending,
      | OutcomeState::Ended(outcome) => Poll::Ready(outcome),
      | OutcomeState::Taken => panic!("DetachedFuture polled after it ended"),
    }
  }

  /// Leaves `waiter` for an outcome that is still to come, and returns what was here
  /// before.
  fn wait(&self, waiter: &mut Option<Waiter<T>>) -> OutcomeState<T> {
    self.state.with(|state| {
      let next = match state {
        | OutcomeState::Running(_) => OutcomeState::Running(waiter.take()),
        | OutcomeState::Ended(_) | OutcomeState::Taken => OutcomeState::Taken,
        | OutcomeState::Closed => OutcomeState::Closed,
      };
      mem::replace(state, next)
    })
  }

  /// Lets go of the waker, or of an outcome that was not taken, for a task that waits no
  /// longer. A callback stays, because nobody has to wait for it.
  pub(super) fn waiter_goes(&self) {
    let previous = self.state.with(|state| match state {
      | OutcomeState::Running(Some(Waiter::Callback(_))) => None,
      | _ => Some(mem::replace(state, OutcomeState::Closed)),
    });
    drop(previous);
  }
}
