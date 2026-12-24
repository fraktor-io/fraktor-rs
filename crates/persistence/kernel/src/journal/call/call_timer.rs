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

//! The time limit of a call that bypasses the circuit breaker.

use alloc::boxed::Box;
use core::{cell::RefCell, mem, task::Waker, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Cancellable, FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
  sync::{Arc, LendCell},
};

enum Phase {
  Running(Option<Waker>),
  Ended,
}

/// A timer of the scheduler. It is cancelled when it is dropped.
pub(super) struct CallTimer {
  phase: Arc<LendCell<RefCell<Phase>>>,
  task: Arc<dyn Cancellable>,
}

impl CallTimer {
  pub(super) fn start(
    limit: Duration,
    scheduler: &dyn Scheduler,
    dispatcher: Arc<dyn TaskExecutor>,
  ) -> Result<Self, ScheduleError> {
    let phase = Arc::new(LendCell::new(RefCell::new(Phase::Running(None))));
    let ending = Arc::clone(&phase);
    let end = FnSchedulerTask::new(move || {
      if let Phase::Running(Some(waker)) = replace(&ending, Phase::Ended) {
        waker.wake();
      }
    });
    let task = scheduler.schedule_once(limit, Arc::from(Box::new(end) as Box<dyn SchedulerTask>), dispatcher)?;
    Ok(Self { phase, task })
  }

  /// Returns whether the time is up, and wakes `waker` when it is not yet.
  pub(super) fn has_ended(&self, waker: &Waker) -> bool {
    let waker = waker.clone();
    let phase = self.phase.lend().expect("nobody takes the timer out");
    let mut phase = phase.borrow_mut();
    match &mut *phase {
      | Phase::Ended => true,
      | Phase::Running(waiting) => {
        let replaced = waiting.replace(waker);
        drop(phase);
        drop(replaced);
        false
      },
    }
  }
}

impl Drop for CallTimer {
  fn drop(&mut self) {
    self.task.cancel();
  }
}

fn replace(phase: &LendCell<RefCell<Phase>>, next: Phase) -> Phase {
  let phase = phase.lend().expect("nobody takes the timer out");
  let mut phase = phase.borrow_mut();
  mem::replace(&mut *phase, next)
}
