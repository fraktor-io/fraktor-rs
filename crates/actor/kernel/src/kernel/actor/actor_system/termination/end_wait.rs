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

//! The wait of a caller for the end of a system.

use core::hint;
use core::time::Duration;

use fraktor_actor_domain::executor::PoolDrainDecision;
use fraktor_actor_port::{execution_host, WakeSignal};

use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;

/// The longest single sleep of a wait, which then looks again. A signal on a
/// clock with a range, such as `Instant`, cannot take a sleep without a limit.
const LONGEST_SLEEP: Duration = Duration::from_secs(60 * 60);

/// One caller that moves the end of its system on, and sleeps while only work
/// of other contexts can move it.
///
/// The caller runs every task that is left by itself, those of the pools
/// included. It then counts the runs that are still going on the threads of
/// the pools, and sleeps on a signal until one of them ends the wait. It
/// registers the signal before it looks for the last time, so a change that
/// comes in between is either found by that look or raises the signal.
///
/// Pekko's `ActorSystem.close` waits for `whenTerminated` alone
/// (`ActorSystem.scala:1137-1141`), because its dispatcher threads and its
/// scheduler do all the work. Here the caller may be the only one that runs
/// some of the tasks.
pub(super) struct EndWait<'a> {
  executor: &'a Arc<Executor>,
  /// What the system was created with, which says how its waiters sleep.
  setup: &'a ActorSystemSetup,
  /// Made when the caller first has to sleep.
  signal: Option<Arc<dyn WakeSignal>>,
  /// How many internal tasks had ended before the last drive.
  epoch: u64,
}

impl<'a> EndWait<'a> {
  /// A caller that waits for the end of the system behind `executor`, created
  /// with `setup`.
  pub(super) const fn new(executor: &'a Arc<Executor>, setup: &'a ActorSystemSetup) -> Self {
    Self { executor, setup, signal: None, epoch: 0 }
  }

  /// Moves the end on until nothing is left that can, or until it would have
  /// to sleep although `enough` holds, and returns `true`. Returns `false`
  /// when the caller has to sleep and the platform has no signal.
  pub(super) fn run(mut self, enough: impl Fn() -> bool) -> bool {
    self.drive();
    loop {
      let decision = self.look();
      if decision == PoolDrainDecision::Idle {
        return true;
      }
      let raised = match (decision, &self.signal) {
        | (PoolDrainDecision::WaitForWorkers, _) if enough() => return true,
        | (PoolDrainDecision::WaitForWorkers, Some(signal)) => signal.wait(self.longest_sleep()),
        | (PoolDrainDecision::WaitForWorkers, None) => return false,
        | _ => false,
      };
      // Whoever raises the signal has made a change that the next look finds.
      // Nobody does for a timer that has come due: a drive fires it.
      if !raised {
        self.drive();
      }
    }
  }

  /// Waits up to `limit` for a pooled system to finish terminating on its own
  /// threads, without driving pool work on the calling thread.
  ///
  /// Returns `true` when termination is over (`when_terminated` completed or
  /// the system closed after a root-guardian failure), and `false` if `limit`
  /// elapsed first (or the host has no wait clock).
  pub(super) fn wait_for_pooled_drop(mut self, limit: Duration) -> bool {
    while Executor::lend(self.executor, |executor| executor.run_one_manual_ready()) {}
    if self.is_over() {
      return true;
    }
    let Some(start) = execution_host().wait_time() else {
      return false;
    };
    let deadline = start.checked_add(limit);
    self.signal = self.new_signal();
    loop {
      if let Some(signal) = &self.signal {
        self.executor.reservations().register(signal);
      }
      if Executor::lend(self.executor, |executor| executor.run_one_manual_ready()) {
        while Executor::lend(self.executor, |executor| executor.run_one_manual_ready()) {}
        continue;
      }
      if self.is_over() {
        return true;
      }
      let remaining = match (deadline, execution_host().wait_time()) {
        | (Some(deadline), Some(now)) => {
          let Some(rem) = deadline.checked_sub(now) else {
            return false;
          };
          if rem.is_zero() {
            return false;
          }
          rem
        },
        | (None, Some(_)) => LONGEST_SLEEP,
        | (_, None) => return false,
      };
      match &self.signal {
        | Some(signal) => {
          let _raised = signal.wait(remaining.min(LONGEST_SLEEP));
        },
        | None => hint::spin_loop(),
      }
    }
  }

  /// Drives a caller-driven system's end as far as it goes, up to `limit`
  /// where the host has a wait clock. Returns `true` when termination is over
  /// (`when_terminated` completed or the system closed after a root-guardian
  /// failure).
  pub(super) fn run_bounded(mut self, limit: Duration) -> bool {
    let deadline = execution_host().wait_time().and_then(|now| now.checked_add(limit));
    self.drive();
    loop {
      if self.is_over() {
        return true;
      }
      match self.look() {
        | PoolDrainDecision::Idle => return self.is_over(),
        | PoolDrainDecision::DrainQueued | PoolDrainDecision::Redrive => {
          if Self::has_passed(deadline) {
            return false;
          }
          self.drive();
        },
        | PoolDrainDecision::WaitForWorkers => {
          let Some(signal) = &self.signal else {
            return false;
          };
          let remaining = match (deadline, execution_host().wait_time()) {
            | (Some(deadline), Some(now)) => {
              let Some(rem) = deadline.checked_sub(now).filter(|rem| !rem.is_zero()) else {
                return false;
              };
              rem
            },
            | (None, Some(_)) => LONGEST_SLEEP,
            | (_, None) => return false,
          };
          if !signal.wait(remaining.min(self.longest_sleep())) {
            self.drive();
          }
        },
      }
    }
  }

  /// Runs what is ready without waiting for anything, and tells what the
  /// end is left with: `Idle` when it is over or nothing that runs can move it
  /// on, `WaitForWorkers` when others still hold it, and `Redrive` when `limit`
  /// has passed and work was still ready.
  pub(super) fn run_ready(mut self, limit: Duration) -> PoolDrainDecision {
    let deadline = execution_host().wait_time().and_then(|now| now.checked_add(limit));
    self.drive();
    loop {
      if self.is_over() {
        return PoolDrainDecision::Idle;
      }
      match self.executor.pool_drain_decision(self.epoch) {
        | PoolDrainDecision::DrainQueued | PoolDrainDecision::Redrive if Self::has_passed(deadline) => {
          return PoolDrainDecision::Redrive;
        },
        | PoolDrainDecision::DrainQueued | PoolDrainDecision::Redrive => self.drive(),
        | decision => return decision,
      }
    }
  }

  /// Lets go of what a system still has when the wait for its end is over.
  /// `over` tells whether the end is. Otherwise the tasks that have not started go
  /// too, and none of them runs.
  pub(super) fn settle(executor: &Executor, over: bool) {
    if !over {
      executor.clear_pending_internal_tasks();
    }
    if !executor.termination_completed() {
      executor.force_release();
    }
    executor.release_waiting_work();
  }

  /// Returns whether termination is over and no work of the system is live.
  fn is_over(&self) -> bool {
    self.executor.end_is_over() && self.executor.reservations().live() == 0
  }

  /// Returns whether the wait clock of the host has reached `deadline`.
  fn has_passed(deadline: Option<Duration>) -> bool {
    matches!((deadline, execution_host().wait_time()), (Some(deadline), Some(now)) if now >= deadline)
  }

  fn drive(&mut self) {
    let executor = self.executor;
    executor.drain_internal_tasks();
    self.epoch = executor.pool_drain_epoch();
    Executor::lend(executor, |executor| executor.run_end_until_idle());
  }

  /// Decides what to do next. When that is to sleep, the signal is registered
  /// and the decision made with it in place.
  fn look(&mut self) -> PoolDrainDecision {
    let executor = self.executor;
    let decision = executor.pool_drain_decision(self.epoch);
    if decision != PoolDrainDecision::WaitForWorkers {
      return decision;
    }
    if self.signal.is_none() {
      self.signal = self.new_signal();
    }
    let Some(signal) = &self.signal else {
      return decision;
    };
    executor.reservations().register(signal);
    executor.pool_drain_decision(self.epoch)
  }

  /// The signal the system's setup makes for its waiters, or one of the
  /// execution host.
  fn new_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    match self.setup.get::<DispatcherPrerequisites>() {
      | Some(prerequisites) => Some(Arc::from(prerequisites.signals().new_signal())),
      | None => execution_host().new_wait_signal().map(Arc::from),
    }
  }

  /// How long to sleep at most: the caller fires the timers of the actors, so
  /// it wakes for the first of them.
  fn longest_sleep(&self) -> Duration {
    self.executor.time_until_next_timer().map_or(LONGEST_SLEEP, |timer| timer.min(LONGEST_SLEEP))
  }
}

impl Drop for EndWait<'_> {
  fn drop(&mut self) {
    if let Some(signal) = &self.signal {
      self.executor.reservations().forget(signal);
    }
  }
}
