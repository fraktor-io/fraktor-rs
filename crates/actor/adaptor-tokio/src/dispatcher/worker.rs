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

//! A long-lived worker that runs the tasks of a queue.

use core::{
  future::poll_fn,
  mem::{self, ManuallyDrop},
  num::NonZeroU32,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  panic::{self, AssertUnwindSafe},
  sync::Arc,
  thread::{self, Builder},
};

use fraktor_actor_domain::executor::RunsBeforeYield;
use fraktor_actor_port::{thread::ThreadNumbers, PanicPayload};
use tokio::{runtime::Handle, sync::futures::OwnedNotified};

use super::run_queue::{Next, RunQueue};

#[cfg(test)]
#[path = "worker_test.rs"]
mod tests;

/// What a worker does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
  /// It takes the next task and runs it.
  Looking,
  /// It has found the queue empty and looks once more before it rests.
  Idle,
  /// It waits for a ring.
  Resting,
  /// It lets the other tasks of its thread go first.
  Yielding,
  /// It has found a closed and empty queue.
  Done,
}

/// Runs the tasks of a [`RunQueue`] one after the other, and leaves the queue
/// when it is dropped, whether or not it has ever been polled.
pub(super) struct Worker {
  pub(super) queue: Arc<RunQueue>,
  pub(super) call: Pin<Box<OwnedNotified>>,
  pub(super) phase: Phase,
  /// Whether the queue still counts the last run.
  has_run: bool,
  runs: RunsBeforeYield,
  /// The panic that has left the last task, until somebody reports it.
  uncaught: Option<PanicPayload>,
  /// Logs the panics that leave its tasks. `None` for a worker of no system.
  numbers: Option<Arc<dyn ThreadNumbers>>,
}

impl Worker {
  pub(super) fn new(queue: Arc<RunQueue>, runs_per_yield: NonZeroU32) -> Self {
    let call = Box::pin(queue.call());
    let runs = RunsBeforeYield::new(runs_per_yield.get());
    Self { queue, call, phase: Phase::Looking, has_run: false, runs, uncaught: None, numbers: None }
  }

  /// This worker with `numbers` as the one that logs the panics that leave its tasks.
  pub(super) fn reporting_to(mut self, numbers: Arc<dyn ThreadNumbers>) -> Self {
    self.numbers = Some(numbers);
    self
  }

  /// Runs tasks until the queue is closed and empty.
  ///
  /// A panic ends the task and not the worker. The system hears of it before the next task
  /// runs, as the task of a fork-join pool tells it in Pekko
  /// (`ForkJoinExecutorConfigurator.scala:82-96`).
  pub(super) async fn work(mut self) {
    while self.phase != Phase::Done {
      self.step().await;
      if let Some(payload) = self.uncaught.take() {
        match &self.numbers {
          | Some(numbers) => report(&**numbers, payload),
          | None => dispose(payload),
        }
      }
    }
  }

  /// Runs tasks until the queue is closed and empty, or a task panics.
  ///
  /// Returns this worker, which goes on with the queue, and the panic, which nobody has
  /// reported yet.
  pub(super) async fn work_until_panic(mut self) -> Option<(Self, PanicPayload)> {
    while self.phase != Phase::Done {
      self.step().await;
      if let Some(payload) = self.uncaught.take() {
        return Some((self, payload));
      }
    }
    None
  }

  /// Takes one step and returns what the worker does next. It keeps the panic of a task.
  pub(super) async fn step(&mut self) -> Phase {
    self.phase = match self.phase {
      | Phase::Looking => self.look(),
      | Phase::Idle if self.queue.rest(self.call.as_mut()) => Phase::Resting,
      | Phase::Idle => Phase::Looking,
      | Phase::Resting => {
        self.call.as_mut().await;
        self.call.set(self.queue.call());
        Phase::Looking
      },
      | Phase::Yielding => {
        yield_to_others().await;
        Phase::Looking
      },
      | Phase::Done => Phase::Done,
    };
    self.phase
  }

  fn look(&mut self) -> Phase {
    match self.queue.next(mem::take(&mut self.has_run)) {
      | Next::Run(task) => self.uncaught = panic::catch_unwind(AssertUnwindSafe(|| task.run())).err(),
      | Next::Rest => return Phase::Idle,
      | Next::Leave => return Phase::Done,
    }
    self.has_run = true;
    if self.runs.end_run() {
      Phase::Yielding
    } else {
      Phase::Looking
    }
  }
}

impl Drop for Worker {
  fn drop(&mut self) {
    if let Some(threads) = self.queue.leave() {
      // Without a thread, the worker for it has left the queue as well, and closed it.
      drop(threads.start(&self.queue));
    }
  }
}

/// Has the system of `numbers` log `payload`, which has left a task of the current thread
/// (`ActorSystem.scala:875-880`), and drops what is left of it.
pub(super) fn report(numbers: &dyn ThreadNumbers, payload: PanicPayload) {
  numbers.uncaught(thread::current().name().unwrap_or_default(), payload).into_iter().for_each(dispose);
}

/// Drops the payload of a panic on a thread of its own, unless it is a text. Its
/// drop may wait for a task that is still in the queue of this worker.
///
/// When there is no thread for it, the payload is dropped right here.
fn dispose(payload: PanicPayload) {
  if payload.is::<&'static str>() || payload.is::<String>() {
    return;
  }
  let context = Handle::try_current().ok();
  contain(|| {
    drop(Builder::new().spawn(move || {
      let _context = context.as_ref().map(Handle::enter);
      contain(|| drop(payload));
    }));
  });
}

/// Runs `act`, stops a panic in it and drops the payload of that panic.
///
/// The drop of a payload that is not a text may panic too. That second panic is
/// stopped as well, and only its own payload stays in memory, because its drop
/// could panic again.
pub(super) fn contain(act: impl FnOnce()) {
  if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(act)) {
    if payload.is::<&'static str>() || payload.is::<String>() {
      drop(payload);
      return;
    }
    if let Err(drop_failure) = panic::catch_unwind(AssertUnwindSafe(move || drop(payload))) {
      let _leaked = ManuallyDrop::new(drop_failure);
    }
  }
}

/// Goes behind the tasks that wait for this thread.
///
/// `tokio::task::yield_now` keeps the waker with the thread until that thread
/// runs out of work. The worker would then wait for an actor that blocks there.
/// A task that wakes itself goes to the end of the queue at once, where other
/// threads can take it.
async fn yield_to_others() {
  let mut yielded = false;
  poll_fn(|context: &mut Context<'_>| {
    if yielded {
      return Poll::Ready(());
    }
    yielded = true;
    context.waker().wake_by_ref();
    Poll::Pending
  })
  .await;
}
