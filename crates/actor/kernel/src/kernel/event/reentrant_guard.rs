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

//! The guard that serializes the logging setup of an event stream.

use alloc::{boxed::Box, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_port::{execution_host, WakeSignal};

use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "reentrant_guard_test.rs"]
mod tests;

/// The value of `usize::MAX`, which names no execution context
/// (`ExecutionHost::context_id`).
const NO_CONTEXT: usize = usize::MAX;

/// The longest a waiting context sleeps before it looks at the guard again.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// A signal a waiting context sleeps on until the holder leaves.
type LeaveSignal = Arc<Box<dyn WakeSignal>>;

/// A lock that the context holding it can take again.
///
/// Mirrors the `ReentrantLock` named `guard` in `LoggingBus`
/// (`Logging.scala`): the context that holds the guard enters again and
/// leaves once per entry, and every other context waits until the holder
/// has left as often as it entered. A context is named by the caller, from
/// the execution host or the boundary (`ExecutionHost::context_id`).
///
/// A waiting context sleeps on a signal of its own from the execution host
/// (`ExecutionHost::new_wait_signal`) and does not spin, so a waiter that
/// preempts the holder does not keep the holder from leaving. The holder
/// wakes every waiter when it leaves its last entry.
///
/// The guard protects no value of its own. The values it serializes stay
/// behind their own short locks, so an entry from further in on the
/// holder's call stack never reaches a value an outer entry is changing.
pub(crate) struct ReentrantGuard {
  state: LockCell<Holding>,
}

/// Who holds the guard, how many times it entered, and who waits.
struct Holding {
  /// The holding context; `NO_CONTEXT` while a caller that names no
  /// context holds it.
  owner: Option<usize>,
  depth: usize,
  waiting: Vec<LeaveSignal>,
}

/// One entry into a [`ReentrantGuard`]; dropping it leaves the guard once.
pub(crate) struct Entered<'a> {
  guard: &'a ReentrantGuard,
}

impl ReentrantGuard {
  pub(crate) fn new() -> Self {
    let holding = Holding { owner: None, depth: 0, waiting: Vec::new() };
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "ReentrantGuard::state", holding) }
  }

  /// Enters the guard for `context`, waiting while another context holds it.
  ///
  /// # Panics
  ///
  /// Panics when the guard is held and `context` is `None`: a caller that
  /// names no context cannot tell an entry from its own call stack, which
  /// must pass, from one of another context, which must wait, and waiting
  /// on its own call stack would never end. Panics as well when another
  /// context holds the guard and the execution host cannot block a caller
  /// (`ExecutionHost::new_wait_signal` is `None`): the only wait left would
  /// spin, and a waiter that preempts the holder would never let it leave.
  pub(crate) fn enter(&self, context: Option<usize>) -> Entered<'_> {
    let mut signal: Option<LeaveSignal> = None;
    loop {
      if let Some(entered) = self.try_enter(context) {
        if let Some(signal) = &signal {
          self.stop_waiting(signal);
        }
        return entered;
      }
      let signal = signal.get_or_insert_with(new_leave_signal);
      if self.wait_on(signal, context) {
        signal.wait(LONGEST_SLEEP);
      }
    }
  }

  /// Enters the guard for `context` when it is free or `context` holds it,
  /// and answers `None` when another context holds it.
  ///
  /// # Panics
  ///
  /// Panics when the guard is held and `context` is `None`, as
  /// [`Self::enter`] does.
  pub(crate) fn try_enter(&self, context: Option<usize>) -> Option<Entered<'_>> {
    let context = named(context);
    let entered = self.state.with(|holding| match (holding.owner, context) {
      | (None, _) => {
        holding.owner = Some(context.unwrap_or(NO_CONTEXT));
        holding.depth = 1;
        Some(true)
      },
      | (Some(_), None) => None,
      | (Some(owner), Some(context)) if owner == context => {
        holding.depth += 1;
        Some(true)
      },
      | (Some(_), Some(_)) => Some(false),
    });
    match entered {
      | Some(true) => Some(Entered { guard: self }),
      | Some(false) => None,
      | None => panic!(
        "the logging guard of the event stream is already held, and the caller names no execution context: \
         re-entrant or concurrent use cannot be told apart"
      ),
    }
  }

  /// Puts `signal` among the waiters while another context than `context`
  /// holds the guard, and answers whether the caller should sleep on it.
  /// The check and the registration share the lock the holder leaves under,
  /// so a leave between the refusal and the sleep is not lost.
  fn wait_on(&self, signal: &LeaveSignal, context: Option<usize>) -> bool {
    let context = named(context);
    self.state.with(|holding| {
      let held_by_another = holding.owner.is_some_and(|owner| Some(owner) != context);
      if held_by_another && !holding.waiting.iter().any(|waiting| Arc::ptr_eq(waiting, signal)) {
        holding.waiting.push(Arc::clone(signal));
      }
      held_by_another
    })
  }

  /// Takes `signal` out of the waiters, if a leave has not already.
  fn stop_waiting(&self, signal: &LeaveSignal) {
    let removed = self.state.with(|holding| {
      holding.waiting.iter().position(|waiting| Arc::ptr_eq(waiting, signal)).map(|at| holding.waiting.swap_remove(at))
    });
    drop(removed);
  }
}

impl Drop for Entered<'_> {
  fn drop(&mut self) {
    let waiting = self.guard.state.with(|holding| {
      holding.depth -= 1;
      if holding.depth == 0 {
        holding.owner = None;
        mem::take(&mut holding.waiting)
      } else {
        Vec::new()
      }
    });
    for signal in waiting {
      signal.notify();
    }
  }
}

/// `context`, or `None` when it names no context.
fn named(context: Option<usize>) -> Option<usize> {
  context.filter(|context| *context != NO_CONTEXT)
}

/// A signal from the execution host for one waiting context.
fn new_leave_signal() -> LeaveSignal {
  let signal = execution_host().new_wait_signal().unwrap_or_else(|| {
    panic!(
      "the logging guard of the event stream is held by another execution context, and the execution host cannot \
       block a caller: waiting would spin, and a waiter that preempts the holder would never let it leave"
    )
  });
  Arc::new(signal)
}
