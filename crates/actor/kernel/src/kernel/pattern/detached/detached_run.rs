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

//! The running side of a detached future.

use alloc::boxed::Box;
use core::any::Any;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll};

use fraktor_actor_port::sync::LockFactory;

use super::detached_outcome::DetachedOutcome;
use super::hand_over::HandOver;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind};
use crate::kernel::sync::{into_waker, Arc, ArcWake, LockCell, SpinLockFactory};

/// Where the work stands between its polls.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
  /// Nothing to do until a wake.
  Waiting,
  /// A poll is on its way, and further wakes add none.
  Scheduled,
  /// A poll runs.
  Polling,
  /// A poll runs, and a wake asked for another one meanwhile.
  Woken,
  /// The work has ended.
  Ended,
}

struct RunState<F> {
  phase: Phase,
  work: Option<Pin<Box<F>>>,
}

/// Work that polls itself on a dispatcher until it ends.
///
/// Its wakers hold it, and it holds the work, which holds its wakers wherever it
/// waits. The end of the work, by its outcome, a panic or a refusal, takes it out
/// and so opens that circle. Work whose last waker is gone goes with it, and lets
/// go of the one that waits.
pub(super) struct DetachedRun<F: Future> {
  state: LockCell<RunState<F>>,
  outcome: Arc<DetachedOutcome<F::Output>>,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl<F> DetachedRun<F>
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  /// Polls `work` for the first time on the caller. The outcome goes to `outcome`.
  pub(super) fn start(work: F, dispatcher: Arc<dyn TaskExecutor>, outcome: Arc<DetachedOutcome<F::Output>>) {
    let state = RunState { phase: Phase::Scheduled, work: Some(Box::pin(work)) };
    let state = LockCell::new(SpinLockFactory.new_lock(), "DetachedRun::state", state);
    Self::take_turn(&Arc::new(Self { state, outcome, dispatcher }));
  }

  /// Polls the work, and hands the next poll over when a wake came meanwhile.
  fn take_turn(run: &Arc<Self>) {
    while Self::poll_once(run) {
      let hand_over = Arc::new(HandOver::begin());
      Self::submit(run, Some(Arc::clone(&hand_over)));
      if !hand_over.end() {
        return;
      }
    }
  }

  /// Runs the scheduled poll. Returns whether a wake asked for another one while
  /// it ran, which is then scheduled.
  fn poll_once(run: &Arc<Self>) -> bool {
    let taken = run.state.with(|state| {
      if state.phase != Phase::Scheduled {
        return None;
      }
      state.phase = Phase::Polling;
      state.work.take()
    });
    let Some(mut work) = taken else {
      return false;
    };
    let waker = into_waker(Arc::new(RunWaker { run: Arc::clone(run) }));
    let polled = catch_unwind(|| work.as_mut().poll(&mut Context::from_waker(&waker)));
    drop(waker);
    let outcome = match polled {
      | Ok(Poll::Pending) => {
        return run.state.with(|state| {
          state.work = Some(work);
          let woken = state.phase == Phase::Woken;
          state.phase = if woken { Phase::Scheduled } else { Phase::Waiting };
          woken
        });
      },
      | Ok(Poll::Ready(output)) => Ok(output),
      | Err(payload) => Err(ActorError::from_panic_payload(payload)),
    };
    run.state.with(|state| state.phase = Phase::Ended);
    run.settle(work, outcome);
    false
  }

  /// Drops the work and hands its outcome over, in this order: the work lets go of
  /// what it holds before the one that waits goes on.
  fn settle(&self, work: Pin<Box<F>>, outcome: Result<F::Output, ActorError>) {
    ignore_unwind(|| drop(work));
    self.outcome.complete(outcome);
  }

  /// Hands the scheduled poll to the dispatcher. A refusal does not unwind into the
  /// caller, which may be a thread of a store.
  fn submit(run: &Arc<Self>, hand_over: Option<Arc<HandOver>>) {
    let turn = PollTurn { run: Some(Arc::clone(run)), hand_over };
    if let Err(payload) = catch_unwind(|| run.dispatcher.execute(Box::new(move || turn.run()))) {
      run.refuse(payload);
    }
  }

  /// Ends the work with the failure of a dispatcher that did not take its poll, as a
  /// step of a Scala `Future` fails that its execution context refuses. The failure
  /// is only reported when the work goes on or has ended without that poll.
  ///
  /// The refused poll may have been dropped before this runs, so that the work is
  /// waiting and another wake can come between the two. Whoever takes the work first
  /// decides. A dispatcher that runs the poll in place and panics after it is taken
  /// for one that refuses, because nothing tells the two apart.
  ///
  /// The work is dropped and the one that waits is woken on the stack of the caller,
  /// which is the one that woke the work.
  fn refuse(&self, payload: Box<dyn Any + Send>) {
    let refused = self.state.with(|state| match state.phase {
      | Phase::Waiting | Phase::Scheduled => {
        state.phase = Phase::Ended;
        state.work.take()
      },
      | Phase::Polling | Phase::Woken | Phase::Ended => None,
    });
    if let Some(work) = refused {
      return self.settle(work, Err(ActorError::from_panic_payload(payload)));
    }
    let (cause_type, message) = describe_panic_payload(payload.as_ref());
    ignore_unwind(|| self.dispatcher.report_failure_with_cause(message.as_deref(), cause_type, Some(payload)));
  }
}

impl<F: Future> DetachedRun<F> {
  /// Notes a poll that its dispatcher dropped without running it, so that a
  /// later wake asks for another one.
  fn lose_turn(&self) {
    self.state.with(|state| {
      if state.phase == Phase::Scheduled {
        state.phase = Phase::Waiting;
      }
    });
  }
}

impl<F: Future> Drop for DetachedRun<F> {
  /// Nothing can wake the work any more. After its end this does nothing.
  fn drop(&mut self) {
    self.outcome.abandon();
  }
}

/// Asks for a poll of the work, on its dispatcher and never on the stack of the
/// one that wakes, unless the dispatcher runs its tasks there.
struct RunWaker<F: Future> {
  run: Arc<DetachedRun<F>>,
}

impl<F> ArcWake for RunWaker<F>
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  fn wake_by_ref(&self) {
    let scheduled = self.run.state.with(|state| {
      let next = match state.phase {
        | Phase::Waiting => Phase::Scheduled,
        | Phase::Polling => Phase::Woken,
        | unchanged => unchanged,
      };
      mem::replace(&mut state.phase, next) == Phase::Waiting
    });
    if scheduled {
      DetachedRun::submit(&self.run, None);
    }
  }
}

/// A poll on its way through the dispatcher.
struct PollTurn<F: Future> {
  /// Taken when the poll begins or goes back to the one that hands it over.
  run: Option<Arc<DetachedRun<F>>>,
  hand_over: Option<Arc<HandOver>>,
}

impl<F> PollTurn<F>
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  fn run(mut self) {
    let Some(run) = self.run.take() else {
      return;
    };
    if !self.hand_over.as_ref().is_some_and(|hand_over| hand_over.give_back()) {
      DetachedRun::take_turn(&run);
    }
  }
}

impl<F: Future> Drop for PollTurn<F> {
  fn drop(&mut self) {
    if let Some(run) = self.run.take() {
      run.lose_turn();
    }
  }
}
