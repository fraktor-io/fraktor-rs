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

//! The messages a finite state machine has the scheduler send to itself.

use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::fsm::{FsmTimerMode, TimerPort, TimerRefusal};
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

impl SharedTables {
  /// Returns the way of the timers of `machine` to the scheduler.
  pub(crate) fn fsm_timer_port(&self, machine: ActorRef) -> TimerPort {
    TimerPort::new(self.self_shared(), machine)
  }

  /// Has the system's scheduler send `message` to `machine` after `delay`, and
  /// again after each `delay` when `mode` repeats it.
  ///
  /// The message has no sender, and it is sent on the dispatcher of the actor
  /// (`FSM.scala:138-150`). The wheel of a system without a monotonic clock
  /// never moves, so the timer is refused there
  /// (`docs/pekko-differences/390-no-clock-timer.yaml`).
  pub(crate) fn schedule_fsm_message(
    &self,
    machine: &ActorRef,
    message: Message,
    delay: Duration,
    mode: FsmTimerMode,
  ) -> Result<Arc<dyn Cancellable>, TimerRefusal> {
    if self.custom_scheduler.is_none() && self.now_opt().is_none() {
      return Err(TimerRefusal::NoClock);
    }
    let scheduler = self.scheduler();
    let (receiver, sender, dispatcher) = (machine.clone(), self.dead_letters(), self.task_executor_of(machine));
    let scheduled = match mode {
      | FsmTimerMode::Single => scheduler.schedule_once_message(delay, receiver, message, sender, dispatcher),
      | FsmTimerMode::FixedDelay => {
        scheduler.schedule_with_fixed_delay_message(delay, delay, receiver, message, sender, dispatcher)
      },
      | FsmTimerMode::FixedRate => {
        scheduler.schedule_at_fixed_rate_message(delay, delay, receiver, message, sender, dispatcher)
      },
    };
    scheduled.map_err(TimerRefusal::Scheduler)
  }
}
