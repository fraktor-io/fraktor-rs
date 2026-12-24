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

use core::future::{poll_fn, Future};
use core::mem::ManuallyDrop;
use core::pin::{pin, Pin};
use core::task::Poll;
use core::time::Duration;

use fraktor_actor_port::{AsyncWakeSignal, TaskSpawner};
use portable_atomic::{AtomicBool, Ordering};

use super::termination::{TerminationFailure, TerminationOutcome};
use super::ActorSystem;
use crate::kernel::actor::Terminated;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "async_drive_test.rs"]
mod tests;

/// Requests shutdown of a system driven by [`ActorSystem::drive_async`].
pub struct DriveControl<S> {
  work: Arc<S>,
  shutdown_requested: AtomicBool,
}

impl<S: AsyncWakeSignal> DriveControl<S> {
  /// Uses the same work signal the system's boundary supplies.
  pub fn new(work: Arc<S>) -> Self {
    Self { work, shutdown_requested: AtomicBool::new(false) }
  }

  /// Asks the driver to start termination on its next turn.
  pub fn request_shutdown(&self) {
    if !self.shutdown_requested.swap(true, Ordering::AcqRel) {
      self.work.notify();
    }
  }
}

impl ActorSystem {
  /// Owns and drives this system until it terminates.
  ///
  /// Each turn runs on the blocking executor supplied by `tasks`. The driver
  /// joins it before starting another. While idle, it waits on the boundary's
  /// work signal and the earliest timer deadline. The caller supplies the
  /// signal through `control`. A shutdown request starts termination and the
  /// driver continues until the system is done. After a failure of the root
  /// guardian the system never terminates, so the driver goes on until its
  /// future is dropped.
  ///
  /// Dropping the future hands off the system for destruction outside the
  /// async executor. A cancelled driver's join can finish before termination.
  ///
  /// # Errors
  ///
  /// Returns a spawner error if a turn could not be joined. A completed driver
  /// returns the system's outcome, like [`Self::when_terminated`].
  pub fn drive_async<S: AsyncWakeSignal, P: TaskSpawner>(
    self,
    control: Arc<DriveControl<S>>,
    tasks: P,
  ) -> impl Future<Output = Result<Result<Terminated, TerminationFailure>, P::Error>> {
    let mut terminated = self.when_terminated();
    let mut system = DrivenSystem::new(self, tasks.detached_dropper());
    async move {
      let mut stopping = false;
      loop {
        let start_shutdown = !stopping && control.shutdown_requested.load(Ordering::Acquire);
        stopping |= start_shutdown;
        match tasks.spawn_blocking(move || system.drive_turn(start_shutdown)).await? {
          | DriveTurn::Finished(outcome) => return Ok(outcome),
          | DriveTurn::Ready(next) => system = next,
          | DriveTurn::Idle(idle) => {
            system = idle;
            let mut wait = pin!(control.work.wait_async(system.next_async_wait()));
            poll_fn(|context| match Pin::new(&mut terminated).poll(context) {
              | Poll::Ready(_) => Poll::Ready(()),
              | Poll::Pending => wait.as_mut().poll(context),
            })
            .await;
          },
        }
      }
    }
  }
}

enum DriveTurn<D: FnOnce(ActorSystem)> {
  Finished(TerminationOutcome),
  Ready(DrivenSystem<D>),
  Idle(DrivenSystem<D>),
}

struct DrivenSystem<D: FnOnce(ActorSystem)> {
  owned: ManuallyDrop<(ActorSystem, D)>,
}

impl<D: FnOnce(ActorSystem)> DrivenSystem<D> {
  fn new(system: ActorSystem, detached_drop: D) -> Self {
    Self { owned: ManuallyDrop::new((system, detached_drop)) }
  }

  fn next_async_wait(&self) -> Option<Duration> {
    self.owned.0.next_async_wait()
  }

  fn drive_turn(self, start_shutdown: bool) -> DriveTurn<D> {
    let mut this = ManuallyDrop::new(self);
    // SAFETY: `this` is wrapped in `ManuallyDrop`, so `Drop::drop` will not run.
    let (mut system, detached_drop) = unsafe { ManuallyDrop::take(&mut this.owned) };
    if start_shutdown {
      system.terminate();
    }
    let terminated = system.when_terminated();
    // A turn that stopped at the catch-up tick budget goes on at once, without
    // waiting for a wake (#1710).
    if !terminated.is_completed() && (system.run_one() || system.scheduler_is_catching_up()) {
      return DriveTurn::Ready(Self::new(system, detached_drop));
    }
    if let Some(outcome) = terminated.result() {
      return DriveTurn::Finished(outcome);
    }
    DriveTurn::Idle(Self::new(system, detached_drop))
  }
}

impl<D: FnOnce(ActorSystem)> Drop for DrivenSystem<D> {
  fn drop(&mut self) {
    // SAFETY: `drop` runs once and `self.owned` is never accessed after this take.
    let (system, detached_drop) = unsafe { ManuallyDrop::take(&mut self.owned) };
    detached_drop(system);
  }
}
