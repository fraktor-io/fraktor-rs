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

//! The moment a task goes from its owner to an executor.

use alloc::boxed::Box;
use core::mem;

use super::submission::{submit, SubmitFailure};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::{effective_context_id, ignore_unwind};
use crate::kernel::sync::{Arc, StaticLockCell};

#[cfg(test)]
#[path = "hand_over_test.rs"]
mod tests;

/// What became of a task that was offered to an executor. A task that comes back has not
/// run.
pub(crate) enum Offer<T> {
  /// The executor has the task, or runs it on another stack.
  Taken,
  /// The executor would run the task on the stack of the caller.
  Here(T),
  /// The executor dropped the task before `execute` returned.
  Dropped(T),
  /// The executor failed instead.
  Refused(T, SubmitFailure),
}

/// Where a task is.
enum Place<T> {
  /// On its way: `execute` has not returned.
  Offered(T),
  /// The executor ran it before `execute` returned, on the stack of the caller.
  RanHere(T),
  /// The executor dropped it before `execute` returned.
  Dropped(T),
  /// With the executor, and `execute` has returned.
  Queued(T),
  Gone,
}

/// A task between its owner and an executor.
struct HandOver<T> {
  context: Option<usize>,
  run: fn(T),
  /// Its lock lies in place: each poll that is handed over has one, and needs no second
  /// allocation for it.
  place: StaticLockCell<Place<T>>,
}

impl<T> HandOver<T> {
  /// Notes that `execute` has returned, and returns where the task was. An executor
  /// that `took` the task keeps it.
  fn end(&self, took: bool) -> Place<T> {
    self.place.with(|place| match mem::replace(place, Place::Gone) {
      | Place::Offered(task) if took => {
        *place = Place::Queued(task);
        Place::Gone
      },
      | found => found,
    })
  }
}

/// A task as its executor has it.
struct Ticket<T>(Arc<HandOver<T>>);

impl<T> Ticket<T> {
  /// Runs the task, but not on the stack of the call that hands it over.
  fn run(self) {
    let here = self.0.context == effective_context_id(None);
    let task = self.0.place.with(|place| match mem::replace(place, Place::Gone) {
      | Place::Offered(task) if here => {
        *place = Place::RanHere(task);
        None
      },
      | Place::Offered(task) | Place::Queued(task) => Some(task),
      | found => {
        *place = found;
        None
      },
    });
    if let Some(task) = task {
      (self.0.run)(task);
    }
  }
}

impl<T> Drop for Ticket<T> {
  /// An executor may drop a task that it does not run. The task goes with it, unless
  /// the call that hands it over can still have it back.
  fn drop(&mut self) {
    let task = self.0.place.with(|place| match mem::replace(place, Place::Gone) {
      | Place::Offered(task) => {
        *place = Place::Dropped(task);
        None
      },
      | Place::Queued(task) => Some(task),
      | found => {
        *place = found;
        None
      },
    });
    drop(task);
  }
}

/// Offers `task` to `executor`, which runs it with `run` on any stack but the one of
/// the caller.
///
/// An executor may run a task before `execute` returns
/// (`CallingThreadDispatcher.scala:248`), and there are callers that cannot bear it: a
/// poll that hands the next one over would deepen its stack each time, and a store that
/// wakes a future may hold the lock that the poll takes. The task then comes back, and
/// so it does from an executor that drops or refuses it at once. Nothing unwinds into the
/// caller: a failure of an executor that did its part is only reported to it, and a panic of
/// that report ends here. Such an executor has run the task or keeps it, where `execute` of
/// Pekko throws to the code that submits. The caller is a poll that has ended or a store that
/// wakes, and none of them may unwind.
///
/// A host that cannot tell its contexts apart ([`effective_context_id`] is `None`) may also give
/// back a task that another thread began before `execute` returned.
pub(crate) fn offer<T: Send + 'static>(executor: &Arc<dyn TaskExecutor>, task: T, run: fn(T)) -> Offer<T> {
  let place = StaticLockCell::new_static("HandOver::place", Place::Offered(task));
  let hand_over = Arc::new(HandOver { context: effective_context_id(None), run, place });
  let ticket = Ticket(Arc::clone(&hand_over));
  let failure = submit(executor, Box::new(move || ticket.run())).err();
  match (hand_over.end(failure.is_none()), failure) {
    | (Place::Offered(task) | Place::Dropped(task), Some(refusal)) => Offer::Refused(task, refusal),
    | (Place::Dropped(task), None) => Offer::Dropped(task),
    | (found, failure) => {
      if let Some(failure) = failure {
        ignore_unwind(|| failure.report_to(executor));
      }
      if let Place::RanHere(task) = found {
        Offer::Here(task)
      } else {
        Offer::Taken
      }
    },
  }
}
