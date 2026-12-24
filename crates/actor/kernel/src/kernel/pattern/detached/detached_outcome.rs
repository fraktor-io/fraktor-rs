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

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::sync::{LockCell, SpinLockFactory};

#[cfg(test)]
#[path = "detached_outcome_test.rs"]
mod tests;

enum OutcomeState<T> {
  Running(Option<Waker>),
  Ended(Result<T, ActorError>),
  Taken,
  /// One side has gone: the work without an outcome, or the one that waited.
  Closed,
}

/// The place where a detached future leaves its outcome, and where the one that
/// waits leaves its waker. It holds nothing of the work.
pub(super) struct DetachedOutcome<T> {
  state: LockCell<OutcomeState<T>>,
}

impl<T> DetachedOutcome<T> {
  /// The outcome of work that still runs.
  pub(super) fn new() -> Self {
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "DetachedOutcome::state", OutcomeState::Running(None)) }
  }

  /// Keeps `outcome` and wakes the one that waits. When that one has gone, `outcome`
  /// is dropped: it may own what holds a waker of the work, and so this outcome.
  pub(super) fn complete(&self, outcome: Result<T, ActorError>) {
    let mut outcome = Some(outcome);
    let previous = self.state.with(|state| match state {
      | OutcomeState::Closed => None,
      | _ => outcome.take().map(|outcome| mem::replace(state, OutcomeState::Ended(outcome))),
    });
    if let Some(OutcomeState::Running(Some(waker))) = previous {
      waker.wake();
    }
    // Nobody is left to see a failure of that drop.
    ignore_unwind(|| drop(outcome));
  }

  /// Lets go of the one that waits, for work that goes without an outcome. That one
  /// never ends, as with a Pekko promise that nobody completes, and what its waker
  /// holds may be what holds this outcome.
  pub(super) fn abandon(&self) {
    let waker = self.state.with(|state| {
      let OutcomeState::Running(waker) = state else {
        return None;
      };
      let waker = waker.take();
      *state = OutcomeState::Closed;
      waker
    });
    drop(waker);
  }

  /// Takes the outcome, or keeps `waker` until there is one.
  ///
  /// # Panics
  ///
  /// Panics when the outcome was taken before.
  pub(super) fn poll(&self, waker: &Waker) -> Poll<Result<T, ActorError>> {
    // Cloned and dropped outside the lock: a waker is code of the caller.
    let mut waker = Some(waker.clone());
    let previous = self.state.with(|state| {
      let next = match state {
        | OutcomeState::Running(_) => OutcomeState::Running(waker.take()),
        | OutcomeState::Ended(_) | OutcomeState::Taken => OutcomeState::Taken,
        | OutcomeState::Closed => OutcomeState::Closed,
      };
      mem::replace(state, next)
    });
    match previous {
      | OutcomeState::Running(_) | OutcomeState::Closed => Poll::Pending,
      | OutcomeState::Ended(outcome) => Poll::Ready(outcome),
      | OutcomeState::Taken => panic!("DetachedFuture polled after it ended"),
    }
  }

  /// Lets go of the waker, or of an outcome that was not taken, for a waiter that goes.
  pub(super) fn waiter_goes(&self) {
    let previous = self.state.with(|state| mem::replace(state, OutcomeState::Closed));
    drop(previous);
  }
}
