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

//! Looks at the receive timeouts of actors that run on threads when a deadline
//! comes, though no actor runs (#36).
//!
//! Pekko books a task on the scheduler for each actor that waits for a
//! `ReceiveTimeout` (`ReceiveTimeout.scala:74-78`). Here the executor's index
//! judges every deadline, because a system without threads has nothing else to
//! judge them, and the scheduler holds one task that looks at the index at the
//! earliest deadline (`docs/pekko-differences/36-receive-timeout-one-booking.yaml`).
//! The task only puts messages in mailboxes: the actors run on their
//! dispatchers.

use alloc::boxed::Box;
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::{wheel_deadline_rounded, Cancellable, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::executor::executor_value::{ActorKey, ExecutorState, SharedTables};
use crate::kernel::sync::{Arc, Weak};

/// A look noted under the executor's lock, to be booked outside it.
pub(super) struct LookRequest {
  at: Duration,
  replaced: Option<Arc<dyn Cancellable>>,
  task: LookTask,
}

/// What one step of a look at the index found.
enum LookStep {
  /// The clock was replaced after it was read.
  ClockMoved,
  /// A deadline came. Nothing is sent when its row was out of date.
  Came(Option<(ActorRef, Duration)>),
  /// No deadline has come. A look is to be booked unless one covers the next.
  Rest(Option<LookRequest>),
}

impl ExecutorState {
  /// Returns whether `key`'s actor runs on the threads of a dispatcher.
  fn runs_on_threads(&self, key: ActorKey) -> bool {
    self.actors.get(&key).is_some_and(|entry| entry.mailbox.pool_slot().is_some())
  }

  fn request_look(&mut self, at: Duration) -> Option<LookRequest> {
    if self.receive_timeout_booking.covers(at) {
      return None;
    }
    let (token, replaced) = self.receive_timeout_booking.book(at);
    Some(LookRequest { at, replaced, task: LookTask { shared: self.self_shared.clone(), token } })
  }

  /// Takes the first deadline of an actor on threads if it has come by `now`.
  fn look_step(&mut self, now: Duration) -> LookStep {
    let first = self.receive_timeout_index.iter().find(|(_, &(key, _))| self.runs_on_threads(key));
    let Some((&row, _)) = first else {
      return LookStep::Rest(None);
    };
    if row.0 <= now {
      LookStep::Came(self.take_receive_timeout(row))
    } else {
      LookStep::Rest(self.request_look(row.0))
    }
  }
}

impl SharedTables {
  /// Notes a look at the deadline that `key`'s actor now waits for, unless the
  /// booked one comes by then or the scheduler has no thread of its own to
  /// make it.
  pub(super) fn request_look_for(&self, state: &mut ExecutorState, key: ActorKey) -> Option<LookRequest> {
    let &(deadline, _) = state.receive_timeout_indexed.get(&key)?;
    if state.receive_timeout_booking.covers(deadline) || !self.scheduler.drives_itself() || !state.runs_on_threads(key)
    {
      return None;
    }
    state.request_look(deadline)
  }

  /// Books the look of `request` on the scheduler, given the time `now`.
  pub(super) fn book_look(&self, request: LookRequest, now: Duration) {
    let LookRequest { at, replaced, task } = request;
    if let Some(replaced) = replaced {
      replaced.cancel();
    }
    // The wheel counts the delay from the next tick boundary, as the deadline
    // was counted. A deadline at that boundary gets the tick after it.
    let tick = self.scheduler.tick_duration();
    let origin = self.scheduler.wheel_origin_nanos(now);
    let soonest = wheel_deadline_rounded(origin, now, tick, tick).unwrap_or(at);
    let delay = at.saturating_sub(soonest).saturating_add(tick);
    let token = task.token;
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(task) as Box<dyn SchedulerTask>);
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(SchedulerThread) as Box<dyn TaskExecutor>);
    let unused = match self.scheduler.schedule_once(delay, task, inline) {
      | Ok(booked) => self.inner.with(|state| state.receive_timeout_booking.keep(token, booked)),
      // Only a scheduler that has shut down refuses the delay of a deadline it
      // accepted. No look is booked then.
      | Err(_) => self.inner.with(|state| state.receive_timeout_booking.come(token)).flatten(),
    };
    if let Some(unused) = unused {
      unused.cancel();
    }
  }

  /// Sends the receive timeouts that have come to the actors on threads, and
  /// books a look at the next one. The start of the system calls it once its
  /// scheduler runs, for the actors that set a timeout before.
  pub(crate) fn look_at_receive_timeouts(&self) {
    if !self.scheduler.drives_itself() {
      return;
    }
    while let Some((now, generation)) = self.now_with_generation() {
      let step =
        self.inner.with(
          |state| {
            if state.clock_generation == generation {
              state.look_step(now)
            } else {
              LookStep::ClockMoved
            }
          },
        );
      match step {
        | LookStep::ClockMoved => {},
        | LookStep::Came(timeout) => self.send_receive_timeout(timeout),
        | LookStep::Rest(request) => {
          if let Some(request) = request {
            self.book_look(request, now);
          }
          return;
        },
      }
    }
  }
}

/// Makes the look of `token`.
struct LookTask {
  shared: Weak<SharedTables>,
  token: u64,
}

impl SchedulerTask for LookTask {
  fn run(&self) {
    let Some(shared) = self.shared.upgrade() else {
      return;
    };
    let come = shared.inner.with(|state| state.receive_timeout_booking.come(self.token));
    if come.is_some() {
      shared.look_at_receive_timeouts();
    }
  }
}

/// Runs a look on the scheduler's own thread, since it runs no actor.
struct SchedulerThread;

impl TaskExecutor for SchedulerThread {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    task();
  }
}
