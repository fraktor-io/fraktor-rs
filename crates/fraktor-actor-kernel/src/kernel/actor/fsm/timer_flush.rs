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

//! The flush of the timer operations a machine's handlers made.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use super::fsm_value::Fsm;
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::fsm::view::FsmTimerOp;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::FsmTimerKind;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::FsmTimerRecord;
use crate::kernel::actor::ActorContext;

#[cfg(feature = "test-support")]
use crate::kernel::actor::fsm::FsmTimerMode;
use crate::kernel::executor::timing::FsmTimerRequest;
/// Flushes the pending timer operations once when the value it guards
/// unwinds, so operations a handler made before it failed still reach
/// the executor. The normal path disarms it and flushes itself, so the
/// flush runs exactly once either way. A flush failure on the unwind
/// path is swallowed, so the original failure keeps propagating. The
/// guard holds the machine and the context as plain mutable borrows
/// and the transition runs through them, so no raw pointer is needed.
use core::mem;
pub(super) struct TimerFlushGuard<'g, 'c, S: Clone + PartialEq + Send + Sync + 'static, D: Send + 'static> {
  pub(super) fsm: &'g mut Fsm<S, D>,
  pub(super) context: &'g mut ActorContext<'c>,
  pub(super) active: bool,
}

impl<S, D> Drop for TimerFlushGuard<'_, '_, S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  fn drop(&mut self) {
    if self.active {
      self.active = false;
      match self.fsm.flush_timer_ops_result(self.context) {
        | Ok(()) => {},
        | Err(_) => {},
      }
    }
  }
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Reflects the timer operations the handlers made into the
  /// executor's deadline index, in the order they were made.
  ///
  /// # Panics
  ///
  /// Panics when a timer cannot be registered because the system has
  /// no monotonic clock, with the same text the executor uses there.
  pub(super) fn flush_timer_ops(&mut self, context: &mut ActorContext<'_>) {
    match self.flush_timer_ops_result(context) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
  }

  /// [`Self::flush_timer_ops`] that reports a registration failure
  /// instead of panicking on it, so a caller that is already unwinding
  /// can swallow the failure and keep the original panic.
  pub(super) fn flush_timer_ops_result(&mut self, context: &mut ActorContext<'_>) -> Result<(), String> {
    let mut failure: Option<String> = None;
    let mut failed_names: Vec<String> = Vec::new();
    // The debug lines of the starts and cancels go out first, in the
    // order the calls were made, as Pekko logs each at its call.
    let debug_lines: Vec<String> = self.timer_state.with(|state| mem::take(&mut state.debug_lines));
    for line in &debug_lines {
      context.log_debug(line);
    }
    let ops: Vec<FsmTimerOp> = self.timer_state.with(|state| mem::take(&mut state.pending_ops));
    for op in ops {
      match op {
        | FsmTimerOp::Start { name, generation, mode, message, delay, started_at } => {
          let request = FsmTimerRequest { mode, message, delay, started_at, instance_id: self.instance_id, generation };
          match context.schedule_fsm_named_timer(&name, request) {
            | Ok(()) => {
              failed_names.retain(|used| used != &name);
            },
            | Err(message) => {
              if failure.is_none() {
                failure = Some(message);
              }
              if !failed_names.contains(&name) {
                failed_names.push(name);
              }
            },
          }
        },
        | FsmTimerOp::Cancel { name } => {
          context.cancel_fsm_named_timer(&name, self.instance_id);
          #[cfg(feature = "test-support")]
          if let Some(handle) = &self.handle {
            handle.remove_timer_record(&name);
          }
        },
        | FsmTimerOp::CancelExecutorOnly { name } => {
          context.cancel_fsm_named_timer(&name, self.instance_id);
        },
      }
    }
    // A timer that could not be registered never fires, so its name
    // leaves the machine's table as well: it must not read as active
    // through the handle, on the normal path or on the unwind path
    // that runs this flush from the guard's drop.
    if !failed_names.is_empty() {
      self.timer_state.with(|state| state.timers.retain(|(used, _)| !failed_names.contains(used)));
    }
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      self.timer_state.with(|state| {
        for (name, entry) in &state.timers {
          let kind = match entry.mode {
            | FsmTimerMode::Single => FsmTimerKind::Single,
            | FsmTimerMode::FixedDelay => FsmTimerKind::FixedDelay,
            | FsmTimerMode::FixedRate => FsmTimerKind::FixedRate,
          };
          handle.set_timer_record(name, FsmTimerRecord::new(entry.generation, kind, Duration::ZERO));
        }
      });
    }
    match failure {
      | Some(message) => Err(message),
      | None => Ok(()),
    }
  }

  /// Cancels the state timer, in the executor and in the machine's own
  /// record, and advances the state generation, as Pekko's `receive`
  /// does for every ordinary message it takes.
  pub(super) fn cancel_state_timer_with_context(&mut self, context: &mut ActorContext<'_>) {
    self.state_generation += 1;
    context.cancel_fsm_state_timer();
    #[cfg(feature = "test-support")]
    self.cancel_state_timer();
  }

  /// Arms the state timer for `timeout` with the current generation.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is over the limit of the scheduler's tick
  /// duration, as Pekko's scheduler rejects such a delay when the
  /// timeout is armed. The panic runs after the move that selected the
  /// timeout, as Pekko's `scheduleTimeout` runs after `makeTransition`
  /// has moved.
  pub(super) fn arm_state_timer_with_context(&mut self, context: &mut ActorContext<'_>, timeout: Duration) {
    match check_max_delay(context.scheduler_tick_duration(), timeout) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
    let generation = self.state_generation;
    match context.schedule_fsm_state_timer(generation, timeout, self.instance_id) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
    #[cfg(feature = "test-support")]
    self.arm_state_timer(timeout);
  }

  /// Arms one more state timer for `timeout` beside the reservation
  /// that already stands, with the current generation, for a
  /// synchronous `set_state`. The standing reservation is neither
  /// cancelled nor replaced, and the generation does not advance.
  #[cfg(feature = "test-support")]
  pub(super) fn arm_state_timer_additional_with_context(&mut self, context: &mut ActorContext<'_>, timeout: Duration) {
    match check_max_delay(context.scheduler_tick_duration(), timeout) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
    let generation = self.state_generation;
    match context.schedule_fsm_state_timer_additional(generation, timeout, self.instance_id) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
    self.arm_state_timer(timeout);
  }

  /// Arms one more state timer for `timeout` beside the reservation
  /// that already stands, with the current generation, for a
  /// synchronous `set_state` that selected the destination's default
  /// timeout. A registration failure is returned to the caller
  /// instead of panicking, so the failure reaches that caller alone
  /// and the machine keeps the state the move entered.
  #[cfg(feature = "test-support")]
  pub(super) fn arm_state_timer_additional_reporting(
    &mut self,
    context: &mut ActorContext<'_>,
    timeout: Duration,
  ) -> Result<(), String> {
    let generation = self.state_generation;
    context.schedule_fsm_state_timer_additional(generation, timeout, self.instance_id)?;
    self.arm_state_timer(timeout);
    Ok(())
  }
}
