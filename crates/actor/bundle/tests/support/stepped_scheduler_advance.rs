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

//! Moving a stepped scheduler's clock, running every task that comes due.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use super::stepped_scheduler::SteppedScheduler;

impl SteppedScheduler {
  /// The deadline of task `id` on the scheduler's clock.
  pub fn deadline(&self, id: usize) -> Duration {
    self.state.lock().unwrap().entries.iter().find(|entry| entry.id == id).expect("a scheduled task").deadline
  }

  /// Runs every task due by `target`, in deadline order, then moves the
  /// clock to `target` unless a task already moved it further.
  pub fn advance_until(&self, target: Duration) {
    loop {
      let next = {
        let mut state = self.state.lock().unwrap();
        let due = state
          .entries
          .iter_mut()
          .filter(|entry| !entry.fired && !entry.cancel.is_cancelled() && entry.deadline <= target)
          .min_by_key(|entry| (entry.deadline, entry.id));
        match due {
          | Some(entry) => {
            entry.fired = true;
            let deadline = entry.deadline;
            let task = Arc::clone(&entry.task);
            state.now = state.now.max(deadline);
            Some(task)
          },
          | None => {
            state.now = state.now.max(target);
            None
          },
        }
      };
      match next {
        | Some(task) => task.run(),
        | None => return,
      }
    }
  }
}
