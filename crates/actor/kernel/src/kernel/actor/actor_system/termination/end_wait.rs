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

use core::time::Duration;

use fraktor_actor_kernel_domain::executor::PoolDrainDecision;
use fraktor_actor_port::{execution_host, WakeSignal};

use crate::kernel::actor::actor_system::ActorSystem;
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
  system: &'a ActorSystem,
  /// Made when the caller first has to sleep.
  signal: Option<Arc<dyn WakeSignal>>,
  /// How many internal tasks had ended before the last drive.
  epoch: u64,
}

impl<'a> EndWait<'a> {
  /// A caller that waits for the end of `system`.
  pub(super) fn new(system: &'a ActorSystem) -> Self {
    Self { system, signal: None, epoch: 0 }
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

  fn drive(&mut self) {
    let executor = &self.system.executor;
    executor.drain_internal_tasks();
    self.epoch = executor.pool_drain_epoch();
    Executor::run_and_publish(executor, |executor| executor.run_end_until_idle());
  }

  /// Decides what to do next. When that is to sleep, the signal is registered
  /// and the decision made with it in place.
  fn look(&mut self) -> PoolDrainDecision {
    let executor = &self.system.executor;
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
    match self.system.setup.get::<DispatcherPrerequisites>() {
      | Some(prerequisites) => Some(Arc::from(prerequisites.signals().new_signal())),
      | None => execution_host().new_wait_signal().map(Arc::from),
    }
  }

  /// How long to sleep at most: the caller fires the timers of the actors, so
  /// it wakes for the first of them.
  fn longest_sleep(&self) -> Duration {
    self.system.executor.time_until_next_timer().map_or(LONGEST_SLEEP, |timer| timer.min(LONGEST_SLEEP))
  }
}

impl Drop for EndWait<'_> {
  fn drop(&mut self) {
    if let Some(signal) = &self.signal {
      self.system.executor.reservations().forget(signal);
    }
  }
}
