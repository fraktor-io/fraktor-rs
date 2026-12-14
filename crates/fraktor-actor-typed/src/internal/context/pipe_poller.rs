// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The poller of the future `pipe_to_self` sends to its actor.

use alloc::{boxed::Box, sync::Arc, task::Wake};
use core::{
  future::Future,
  pin::Pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Waker},
};

use fraktor_actor_typed_domain::context::{PipePollEnd, PipePollState};
use spin::Mutex;

use crate::{
  context::PipedRun,
  internal::context::{HandOverMark, PollInProgress},
};

#[cfg(test)]
#[path = "pipe_poller_test.rs"]
mod tests;

/// A piped future, which sends its result when it is ready.
type PipedFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Hands a run of the poller to a later turn.
type ScheduleRun = Box<dyn Fn(PipedRun) + Send + Sync>;

/// Polls a piped future where Pekko's `parasitic` execution context runs
/// the callback of `pipeToSelf` (`ActorContextImpl.scala:280-283`), without
/// ever re-entering the future on the stack of the code that wakes it.
///
/// The poller is the future's waker. It polls the future once where it
/// starts. A wake after that only hands one run to a later turn through
/// `schedule`, and a run polls the future at most once; a wake while a run
/// is outstanding changes nothing, and a wake during a poll hands another
/// run over when the poll ends. The future is taken out of its slot while it
/// is polled, without a lock held, and goes back before the run ends. A
/// ready future is dropped, so that the poller and the wakers the future
/// kept do not hold each other.
pub(crate) struct PipePoller {
  state: Mutex<PipePollState>,
  future: Mutex<Option<PipedFuture>>,
  schedule: ScheduleRun,
  handing: AtomicUsize,
}

impl PipePoller {
  /// A poller of `future` with its first poll handed over, which hands a
  /// run to `schedule` whenever the future is woken after that poll, until
  /// it is ready or the poller is stopped.
  pub(crate) fn new(future: PipedFuture, schedule: ScheduleRun) -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(PipePollState::Scheduled),
      future: Mutex::new(Some(future)),
      schedule,
      handing: AtomicUsize::new(0),
    })
  }

  /// Polls the future at most once, if a run was handed over.
  pub(crate) fn run(self: &Arc<Self>) {
    if !self.start_poll() {
      return;
    }
    let waker = Waker::from(Arc::clone(self));
    let mut context = Context::from_waker(&waker);
    let polling = PollInProgress::new(self);
    let mut future = self.take_future();
    let ready = future.as_mut().poll(&mut context).is_ready();
    polling.end();
    if ready {
      self.end_ready_poll();
      drop(future);
      return;
    }
    let previous = self.future.lock().replace(future);
    debug_assert!(previous.is_none(), "the piped future has one poller");
    match self.end_pending_poll() {
      | PipePollEnd::Again => self.hand_over(),
      | PipePollEnd::Wait => {},
      | PipePollEnd::Release => self.release(),
    }
  }

  /// Stops the poller as its system stops: a later wake hands nothing over,
  /// and the future is released now, or by the run polling it when its poll
  /// ends.
  pub(crate) fn stop(&self) {
    let releases = {
      let mut state = self.state.lock();
      let (next, releases) = state.on_system_stop();
      *state = next;
      releases
    };
    if releases {
      self.release();
    }
  }

  /// Releases the future when the run handed over is dropped without
  /// running, so that a waker kept outside does not keep it.
  pub(crate) fn drop_run(&self) {
    let releases = {
      let mut state = self.state.lock();
      let (next, releases) = state.on_run_dropped();
      *state = next;
      releases
    };
    if releases {
      self.release();
    }
  }

  fn release(&self) {
    let future = self.future.lock().take();
    drop(future);
  }

  /// Returns whether a run of this poller is being handed over, on this
  /// stack or another.
  pub(crate) fn is_handing_over(&self) -> bool {
    self.handing.load(Ordering::SeqCst) > 0
  }

  /// Hands a run over to `schedule`, counted as handing over meanwhile.
  pub(crate) fn hand_over(self: &Arc<Self>) {
    let marked = HandOverMark::new(&self.handing);
    (self.schedule)(PipedRun::new(Arc::clone(self)));
    drop(marked);
  }

  fn start_poll(&self) -> bool {
    let mut state = self.state.lock();
    let (next, polls) = state.on_poll_start();
    *state = next;
    polls
  }

  fn end_ready_poll(&self) {
    let mut state = self.state.lock();
    let (next, _) = state.on_poll_end(true);
    *state = next;
  }

  /// Ends a poll that left the future pending, and decides under the same
  /// lock what this run does next (`PipePollState::on_pending_poll_end`).
  fn end_pending_poll(&self) -> PipePollEnd {
    let mut state = self.state.lock();
    let (next, end) = state.on_pending_poll_end();
    *state = next;
    end
  }

  fn take_future(&self) -> PipedFuture {
    self.future.lock().take().expect("only the run that polls takes the piped future")
  }
}

impl Wake for PipePoller {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    let schedules = {
      let mut state = self.state.lock();
      let (next, schedules) = state.on_wake();
      *state = next;
      schedules
    };
    if schedules {
      self.hand_over();
    }
  }
}
