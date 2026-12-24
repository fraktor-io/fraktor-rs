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

//! Looks at the receive timeouts of actors that can run without driving when a
//! deadline comes, though no actor runs (#36, #2519).
//!
//! Pekko books a task on the scheduler for each actor that waits for a
//! `ReceiveTimeout` (`ReceiveTimeout.scala:74-78`). Here the executor's index
//! judges every deadline, because a system without threads has nothing else to
//! judge them, and the scheduler holds one task that looks at the index at the
//! earliest deadline. For pool actors the task hands each message to the
//! dispatcher of its actor, which puts it in the mailbox (#2493); for
//! calling-thread actors it sends the message inline on the scheduler's timer
//! thread (`LightArrayRevolverScheduler.scala:403-414`,
//! `CallingThreadDispatcher.scala:248`, #2519).

use alloc::boxed::Box;
use core::time::Duration;

use super::receive_timeout::DueReceiveTimeout;
use crate::kernel::actor::scheduler::wheel::WheelDue;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, LightArrayRevolverScheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::executor::executor_value::{ActorKey, ExecutorState, SharedTables};
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "receive_timeout_look_test.rs"]
mod tests;

/// A look noted under the executor's lock, to be booked outside it.
pub(super) struct LookRequest {
  due: WheelDue,
  replaced: Option<Arc<dyn Cancellable>>,
  task: LookTask,
}

/// What one step of a look at the index found.
enum LookStep {
  /// The clock was replaced after it was read.
  ClockMoved,
  /// A deadline came. Nothing is sent when its row was out of date.
  Came(Option<DueReceiveTimeout>),
  /// No deadline has come. A look is to be booked unless one covers the next.
  Rest(Option<LookRequest>),
}

impl ExecutorState {
  /// Returns whether `key`'s actor can run without somebody driving the system:
  /// either on a dispatcher's thread pool or on a calling-thread dispatcher
  /// (whose task runs inline on the scheduler's timer thread, matching
  /// `CallingThreadDispatcher.executeTask`, `CallingThreadDispatcher.scala:248`).
  fn runs_without_driving(&self, key: ActorKey) -> bool {
    self
      .receive_timeouts
      .get(&key)
      .and_then(|(_, weak)| weak.upgrade())
      .filter(|target| target.actor_node().is_some_and(|node| node.is_active()))
      .is_some_and(|target| {
        target
          .mailbox_endpoint()
          .is_some_and(|mailbox| mailbox.pool_slot().is_some() || mailbox.runs_on_calling_thread())
      })
  }

  fn request_look(
    &mut self,
    now: Duration,
    at: Duration,
    scheduler: &LightArrayRevolverScheduler,
  ) -> Option<LookRequest> {
    if self.receive_timeout_booking.covers(at) {
      return None;
    }
    // A timeout too long for the scheduler was refused before it got a deadline.
    let due = scheduler.due_time(now, at).ok()?;
    let (token, replaced) = self.receive_timeout_booking.book(at);
    Some(LookRequest { due, replaced, task: LookTask { shared: self.self_shared.clone(), token } })
  }

  /// Takes the first deadline of an actor that runs without driving if it has
  /// come by `now`.
  fn look_step(&mut self, now: Duration, scheduler: &LightArrayRevolverScheduler) -> LookStep {
    let first = self.receive_timeout_index.iter().find(|(_, &(key, _))| self.runs_without_driving(key));
    let Some((&row, _)) = first else {
      return LookStep::Rest(None);
    };
    if row.0 <= now {
      LookStep::Came(self.take_receive_timeout(row))
    } else {
      LookStep::Rest(self.request_look(now, row.0, scheduler))
    }
  }
}

impl SharedTables {
  /// Notes a look at the deadline that `key`'s actor now waits for, unless the
  /// booked one comes by then or the scheduler has no thread of its own to
  /// make it.
  pub(super) fn request_look_for(
    &self,
    state: &mut ExecutorState,
    key: ActorKey,
    now: Duration,
  ) -> Option<LookRequest> {
    let &(deadline, _) = state.receive_timeout_indexed.get(&key)?;
    if state.receive_timeout_booking.covers(deadline)
      || !self.scheduler.drives_itself()
      || !state.runs_without_driving(key)
    {
      return None;
    }
    state.request_look(now, deadline, &self.scheduler)
  }

  /// Books the look of `request` on the scheduler.
  pub(super) fn book_look(&self, request: LookRequest) {
    let LookRequest { due, replaced, task } = request;
    if let Some(replaced) = replaced {
      replaced.cancel();
    }
    let token = task.token;
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(task) as Box<dyn SchedulerTask>);
    // The look runs on the scheduler's own thread, since it runs no actor.
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    let unused = match self.scheduler.schedule_at(due, task, inline) {
      | Ok(booked) => self.inner.with(|state| state.receive_timeout_booking.keep(token, booked)),
      // The scheduler has shut down. No look is booked then.
      | Err(_) => self.inner.with(|state| state.receive_timeout_booking.come(token)).flatten(),
    };
    if let Some(unused) = unused {
      unused.cancel();
    }
  }

  /// Sends the receive timeouts that have come to the actors on threads, and
  /// books a look at the next one.
  fn look_at_receive_timeouts(&self) {
    if !self.scheduler.drives_itself() {
      return;
    }
    while let Some((now, generation)) = self.now_with_generation() {
      let step = self.inner.with(|state| {
        if state.clock_generation == generation {
          state.look_step(now, &self.scheduler)
        } else {
          LookStep::ClockMoved
        }
      });
      match step {
        | LookStep::ClockMoved => {},
        | LookStep::Came(timeout) => self.send_receive_timeout(timeout),
        | LookStep::Rest(request) => {
          if let Some(request) = request {
            self.book_look(request);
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
