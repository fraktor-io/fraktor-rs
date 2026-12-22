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

//! The faults the circuit breaker's MBT drives a stepped scheduler into: a
//! refused delay, one task run alone, and a clock that moves while no task
//! runs.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use super::stepped_scheduler::SteppedScheduler;

impl SteppedScheduler {
  /// Refuses, from now on, every task whose delay `refuses` answers `true`
  /// for, as a scheduler refuses a delay beyond its range.
  pub fn refuse_when(&self, refuses: impl Fn(Duration) -> bool + Send + Sync + 'static) {
    let replaced = self.refusal.lock().unwrap().replace(Arc::new(refuses));
    drop(replaced);
  }

  /// Runs task `id` alone, moving the clock to its deadline if it is still
  /// ahead. Other tasks due by then keep waiting.
  pub fn fire(&self, id: usize) {
    let task = {
      let mut state = self.state.lock().unwrap();
      let entry = state.entries.iter_mut().find(|entry| entry.id == id).expect("a scheduled task");
      assert!(!entry.fired && !entry.cancel.is_cancelled(), "task {id} still waits");
      entry.fired = true;
      let deadline = entry.deadline;
      let task = Arc::clone(&entry.task);
      state.now = state.now.max(deadline);
      task
    };
    task.run();
  }

  /// Moves the clock `by` without running any task, as time passes while a
  /// thread is held up.
  pub fn stall(&self, by: Duration) {
    let mut state = self.state.lock().unwrap();
    state.now += by;
  }
}
