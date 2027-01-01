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

//! A result that several can wait for, and the one that gives it.
//!
//! It stands for what a Scala `Promise` and its `Future` share. A callback runs where
//! the result is given, as under `ExecutionContext.parasitic`, so a callback that belongs
//! on a dispatcher hands itself over.

mod outcome_completer;
mod outcome_handle;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem;
use core::task::Waker;

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

pub(crate) use outcome_completer::OutcomeCompleter;
pub(crate) use outcome_handle::OutcomeHandle;

#[cfg(test)]
#[path = "shared_outcome_test.rs"]
mod tests;

type OutcomeCallback<R> = Box<dyn FnOnce(Arc<R>) + Send>;

enum Phase<R> {
  Pending {
    callbacks: DropOneByOne<Vec<OutcomeCallback<R>>>,
    /// The waker of each handle that waits, by the number of the handle.
    wakers: DropOneByOne<Vec<(u64, Waker)>>,
  },
  /// The result is kept for the handles. It goes with the last one.
  Completed(Option<Arc<R>>),
  /// The completer has gone without a result, so nobody will ever get one.
  Abandoned,
}

struct OutcomeState<R> {
  phase: Phase<R>,
  /// How many handles there are. A callback has given its handle up.
  handles: usize,
  next_handle: u64,
}

/// The place of one result.
///
/// Callbacks, wakers and results are code of the caller. They are cloned, called and
/// dropped outside the lock.
struct SharedOutcome<R> {
  state: LockCell<OutcomeState<R>>,
}

impl<R> SharedOutcome<R> {
  fn new() -> Self {
    let phase = Phase::Pending { callbacks: DropOneByOne::default(), wakers: DropOneByOne::default() };
    let state = OutcomeState { phase, handles: 1, next_handle: 1 };
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "SharedOutcome::state", state) }
  }
}

impl<R> OutcomeState<R> {
  /// Gives one handle up. Returns what only that handle kept.
  fn let_go(&mut self, handle: u64) -> (Option<Arc<R>>, Option<Waker>) {
    self.handles -= 1;
    match &mut self.phase {
      | Phase::Pending { wakers, .. } => {
        let waiting = wakers.iter().position(|(waiter, _)| *waiter == handle);
        (None, waiting.map(|index| wakers.swap_remove(index).1))
      },
      | Phase::Completed(result) if self.handles == 0 => (mem::take(result), None),
      | Phase::Completed(_) | Phase::Abandoned => (None, None),
    }
  }
}

/// Makes the two sides of a result: the one that gives it, and the first that waits.
pub(crate) fn shared_outcome<R: Send + Sync + 'static>() -> (OutcomeCompleter<R>, OutcomeHandle<R>) {
  let shared = Arc::new(SharedOutcome::new());
  (OutcomeCompleter::new(Arc::clone(&shared)), OutcomeHandle::first(shared))
}

/// Takes the value out of `result`, or clones it while others still hold it.
pub(crate) fn unshare<R: Clone>(result: Arc<R>) -> R {
  Arc::try_unwrap(result).unwrap_or_else(|shared| (*shared).clone())
}
