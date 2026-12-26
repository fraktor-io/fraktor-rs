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

//! The tasks that a step of the wheel took out.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;

use crate::kernel::actor::scheduler::wheel_state::WheelState;
use crate::kernel::actor::scheduler::TaskHolder;
use crate::kernel::sync::{Arc, LockCell};
use fraktor_actor_port::supervision::FailureCatcher;

/// The tasks that a step took out of the wheel and runs outside its lock, and the
/// turn to step the wheel, which the step has until they have run (#3067).
///
/// Dropping it restores the tasks that did not run and ends the turn. So when
/// [`run`](Self::run) unwinds mid-tick (for example when `report_failure_with_cause`
/// or a `TaskHolder` destructor panics), a replacement driver thread or the next
/// drive executes them, or `clear_all` discards them if the restart fails (#2880).
pub(crate) struct TakenTasks<'a> {
  wheel: &'a LockCell<WheelState>,
  remaining: VecDeque<Arc<TaskHolder>>,
  /// Where the wheel stood when the step had taken the tasks. It may move while they run.
  taken_at: i64,
  /// The turn ends with this step. It does not when the step runs inside a task.
  ends_turn: bool,
}

impl<'a> TakenTasks<'a> {
  /// Wraps `tasks`, for which `context` was given the turn. `taken_at` is the answer of
  /// `WheelState::ticks_stepped` after the step took them, and `ends_turn` that of
  /// `WheelState::begin_turn`.
  pub(crate) fn new(
    wheel: &'a LockCell<WheelState>,
    tasks: Vec<Arc<TaskHolder>>,
    taken_at: i64,
    ends_turn: bool,
  ) -> Self {
    Self { wheel, remaining: VecDeque::from(tasks), taken_at, ends_turn }
  }

  /// Runs the tasks and returns whether the caller has to look at the wheel again, for
  /// a context that was turned away meanwhile.
  pub(crate) fn run(mut self, catcher: Option<&Arc<dyn FailureCatcher>>) -> bool {
    while let Some(holder) = self.remaining.pop_front() {
      holder.execute_task_with_catcher(catcher);
      drop(holder);
    }
    self.settle()
  }

  fn settle(&mut self) -> bool {
    let remaining = mem::take(&mut self.remaining);
    let ends_turn = mem::take(&mut self.ends_turn);
    if remaining.is_empty() && !ends_turn {
      return false;
    }
    self.wheel.with(|wheel| {
      wheel.restore_pending_due(remaining, self.taken_at);
      ends_turn && wheel.end_turn()
    })
  }
}

impl Drop for TakenTasks<'_> {
  fn drop(&mut self) {
    self.settle();
  }
}
