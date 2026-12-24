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

//! The state timer of a machine, which the executor holds.

#[cfg(feature = "test-support")]
use alloc::string::String;
use core::time::Duration;

use super::fsm_value::Fsm;
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::ActorContext;

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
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
    match context.schedule_fsm_state_timer(generation, timeout) {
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
    match context.schedule_fsm_state_timer_additional(generation, timeout) {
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
    context.schedule_fsm_state_timer_additional(generation, timeout)?;
    self.arm_state_timer(timeout);
    Ok(())
  }
}
