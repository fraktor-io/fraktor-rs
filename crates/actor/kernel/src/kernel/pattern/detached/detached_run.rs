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
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use fraktor_actor_domain::pattern::detached::{PollEnd, RunPhase};
use fraktor_actor_port::sync::LockFactory;

use super::detached_outcome::DetachedOutcome;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_context::{offer, report_panic_of, run_past, Detour, Offer, PendingWork, SubmitFailure};
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::sync::{into_waker, Arc, ArcWake, LockCell, SpinLockFactory, Weak};

/// A future whose polls and whose outcome may move between threads.
pub(super) trait Detachable: Future<Output: Send + 'static> + Send + 'static {}

impl<F: Future<Output: Send + 'static> + Send + 'static> Detachable for F {}

/// Work that has not ended, and the place for its outcome.
struct Work<F: Detachable> {
  future: Pin<Box<F>>,
  outcome: Arc<DetachedOutcome<F::Output>>,
}

struct RunState<F: Detachable> {
  phase: RunPhase,
  /// A poll takes the work out while it runs.
  work: Option<Work<F>>,
}

/// Work that polls itself on a dispatcher until it ends.
///
/// Its wakers hold it, and it holds the work, which holds its wakers wherever it
/// waits. The end of the work, by its outcome, a panic or a refusal, takes it out
/// and so opens that circle. Work whose last waker is gone goes with it, and lets
/// go of the one that waits.
///
/// A store may hold a lock while it wakes the work or drops its waker, and the work may
/// take the same lock in a poll or as it is dropped. So neither happens on that stack as
/// long as the [`Detour`] of the dispatcher takes it.
pub(super) struct DetachedRun<F: Detachable> {
  state: LockCell<RunState<F>>,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl<F: Detachable> DetachedRun<F> {
  /// Polls `future` for the first time on the caller. The outcome goes to `outcome`, for which
  /// nobody waits yet, so its end has no failure to report to the caller.
  pub(super) fn start(future: F, dispatcher: Arc<dyn TaskExecutor>, outcome: Arc<DetachedOutcome<F::Output>>) {
    let work = Work { future: Box::pin(future), outcome };
    let state = RunState { phase: RunPhase::Scheduled, work: Some(work) };
    let state = LockCell::new(SpinLockFactory.new_lock(), "DetachedRun::state", state);
    let run = Arc::new(Self { state, dispatcher });
    PollTurn::of(&run).run();
    if let Some(detour) = run.dispatcher.detour() {
      detour.keep(|| Box::new(Arc::downgrade(&run)));
    }
  }

  /// Takes the work for the poll that was handed over, unless the work has ended.
  fn begin_poll(&self) -> Option<Work<F>> {
    self.state.with(|state| {
      let (phase, polls) = state.phase.on_poll_begins();
      state.phase = phase;
      if polls {
        state.work.take()
      } else {
        None
      }
    })
  }

  /// Ends the work without a poll. Returns it, unless a poll has it, which then lets it
  /// go.
  fn release(&self) -> Option<Work<F>> {
    self.state.with(|state| {
      let (phase, releases) = state.phase.on_release();
      state.phase = phase;
      if releases {
        state.work.take()
      } else {
        None
      }
    })
  }

  /// What is left to do for `work`, which has ended with `result`, or without one when
  /// nothing will poll it any more.
  fn remains(&self, work: Work<F>, result: Option<Result<F::Output, ActorError>>) -> Remains<F> {
    Remains { work: Some(work), result, dispatcher: Arc::clone(&self.dispatcher) }
  }
}

impl<F: Detachable> Drop for DetachedRun<F> {
  /// Nothing can wake the work any more. After its end this does nothing.
  fn drop(&mut self) {
    if let Some(work) = self.state.with(|state| state.work.take()) {
      let remains = self.remains(work, None);
      Detour::run(&self.dispatcher, move || drop(remains));
    }
  }
}

impl<F: Detachable> PendingWork for Weak<DetachedRun<F>> {
  fn is_over(&self) -> bool {
    self.strong_count() == 0
  }

  fn release(&self) {
    let Some(run) = self.upgrade() else {
      return;
    };
    if run.dispatcher.detour().is_some_and(|detour| detour.outlives_system(&run.dispatcher)) {
      return;
    }
    if let Some(work) = run.release() {
      drop(run.remains(work, None));
    }
  }
}

/// Work that has ended. Its end drops the future, which so lets go of what it holds, and
/// then tells the one that waits. A panic of that goes to the dispatcher of the work, as
/// one that leaves `Promise.complete` goes to the context whose task completes the promise.
struct Remains<F: Detachable> {
  /// Taken by the drop.
  work: Option<Work<F>>,
  result: Option<Result<F::Output, ActorError>>,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl<F: Detachable> Remains<F> {
  /// Ends the work in a task of the dispatcher. A panic of the report leaves that task.
  fn end_in_task(mut self) {
    self.end();
  }

  fn end(&mut self) {
    let Some(Work { future, outcome }) = self.work.take() else {
      return;
    };
    ignore_unwind(|| drop(future));
    let result = self.result.take();
    let tell = || match result {
      | Some(result) => outcome.complete(result),
      | None => outcome.abandon(),
    };
    report_panic_of(tell, &self.dispatcher);
  }
}

impl<F: Detachable> Drop for Remains<F> {
  /// Ends the work where no poll does. A panic of the report ends here: whoever drops the last
  /// waker, or refuses a poll, is no frame of Pekko, and a second panic in a drop aborts.
  fn drop(&mut self) {
    ignore_unwind(|| self.end());
  }
}

/// Asks for a poll of the work, on its dispatcher, or at the [`Detour`] where the
/// dispatcher would run it on the stack of the one that wakes.
struct RunWaker<F: Detachable> {
  run: Arc<DetachedRun<F>>,
}

impl<F: Detachable> ArcWake for RunWaker<F> {
  fn wake_by_ref(&self) {
    let hands_over = self.run.state.with(|state| {
      let (phase, hands_over) = state.phase.on_wake();
      state.phase = phase;
      hands_over
    });
    if !hands_over {
      return;
    }
    let dispatcher = &self.run.dispatcher;
    match offer(dispatcher, PollTurn::of(&self.run), PollTurn::run) {
      | Offer::Taken => {},
      | Offer::Here(turn) => {
        let passed = Arc::clone(dispatcher);
        Detour::run(dispatcher, move || run_past(&passed, || turn.run()));
      },
      | Offer::Dropped(turn) => drop(turn),
      | Offer::Refused(turn, refusal) => {
        if let Some(remains) = turn.refuse(refusal) {
          Detour::run(dispatcher, move || drop(remains));
        }
      },
    }
  }
}

/// A poll on its way. An executor that drops it leaves the work to a later wake.
struct PollTurn<F: Detachable> {
  /// Taken when the poll begins, or when it is refused.
  run: Option<Arc<DetachedRun<F>>>,
}

impl<F: Detachable> PollTurn<F> {
  fn of(run: &Arc<DetachedRun<F>>) -> Self {
    Self { run: Some(Arc::clone(run)) }
  }

  /// Polls the work here, and again as long as the next poll comes back.
  fn run(self) {
    let mut turn = Some(self);
    while let Some(here) = turn {
      turn = here.poll();
    }
  }

  /// Polls the work once. Returns the next poll when a wake asked for one meanwhile and
  /// the dispatcher would run it on this stack.
  fn poll(mut self) -> Option<Self> {
    let run = self.run.take()?;
    let mut work = run.begin_poll()?;
    let waker = into_waker(Arc::new(RunWaker { run: Arc::clone(&run) }));
    let polled = catch_unwind(|| work.future.as_mut().poll(&mut Context::from_waker(&waker)));
    drop(waker);
    let result = match polled {
      | Ok(Poll::Pending) => return Self::after_pending(&run, work),
      | Ok(Poll::Ready(output)) => Ok(output),
      | Err(payload) => Err(ActorError::from_panic_payload(payload)),
    };
    run.state.with(|state| state.phase = RunPhase::Ended);
    run.remains(work, Some(result)).end_in_task();
    None
  }

  /// Puts `work` back until its next poll, which it hands over when a wake asked for one.
  /// Work that ended during its poll goes here.
  fn after_pending(run: &Arc<DetachedRun<F>>, work: Work<F>) -> Option<Self> {
    let mut work = Some(work);
    let end = run.state.with(|state| {
      let (phase, end) = state.phase.on_poll_pends();
      state.phase = phase;
      if end != PollEnd::Release {
        state.work = work.take();
      }
      end
    });
    if let Some(work) = work {
      drop(run.remains(work, None));
    }
    if end != PollEnd::Again {
      return None;
    }
    match offer(&run.dispatcher, Self::of(run), Self::run) {
      | Offer::Here(turn) => return Some(turn),
      | Offer::Refused(turn, refusal) => drop(turn.refuse(refusal)),
      | Offer::Taken | Offer::Dropped(_) => {},
    }
    None
  }

  /// Ends the work with the failure of a dispatcher that did not take its poll, as a
  /// step of a Scala `Future` fails that its execution context refuses
  /// (`Dispatcher.scala:103-118`). Returns what is left to do. A refusal of work that
  /// has ended meanwhile is only reported. Pekko has no poll that comes too late, so no frame
  /// stands above that report, and a panic of it ends here.
  fn refuse(mut self, refusal: SubmitFailure) -> Option<Remains<F>> {
    let run = self.run.take()?;
    if let Some(work) = run.release() {
      return Some(run.remains(work, Some(Err(refusal.into_error()))));
    }
    ignore_unwind(|| refusal.report_to(&run.dispatcher));
    None
  }
}

impl<F: Detachable> Drop for PollTurn<F> {
  fn drop(&mut self) {
    if let Some(run) = self.run.take() {
      run.state.with(|state| state.phase = state.phase.on_turn_lost());
    }
  }
}
