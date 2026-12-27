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

//! What a finite state machine does from outside its handlers: `initialize`,
//! and the named timers that its constructor, or an actor that wraps the
//! machine, starts and cancels.

use core::time::Duration;

use crate::kernel::actor::error::FsmInitializationError;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmTimerMode;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

#[cfg(all(test, feature = "test-support"))]
#[path = "construction_test.rs"]
mod tests;

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Verifies the initial state and makes the machine's move into it.
  ///
  /// Mirrors `FSM.initialize()` (`FSM.scala:700-701`), which runs
  /// `makeTransition(currentState)` at the call. The transition handlers and
  /// the listeners registered so far hear the move from the initial state to
  /// itself, and the state timer is armed for the timeout registered so far.
  /// Call it last in the recipe of the actor. An actor that wraps the machine
  /// may also call it in `pre_start` or `post_restart`.
  ///
  /// An initial state without a state function is a failure. The machine logs
  /// `Next state ... does not exist`, ends the timers started so far, and
  /// calls the termination handler set so far. The reason stays recorded, so
  /// the stop that follows neither calls a handler nor ends a timer started
  /// later (`FSM.scala:933-946`).
  ///
  /// A later call makes the move into the current state again. It arms a
  /// state timer beside the one that stands. Unlike the original, it does not
  /// send the replies of the last move again: a message belongs to the actor
  /// that received it.
  ///
  /// # Errors
  ///
  /// Returns [`FsmInitializationError::NotStarted`] when
  /// [`start_with`](Self::start_with) was not called, as Pekko throws
  /// `IllegalStateException`, [`FsmInitializationError::Schedule`] when the
  /// scheduler refuses the timeout of the state, and
  /// [`FsmInitializationError::TransitionHandler`] when a transition handler
  /// fails. A `pre_start` that passes the error on fails the start of the actor.
  pub fn initialize(&mut self, context: &mut ActorContext<'_>) -> Result<(), FsmInitializationError> {
    let Some((state, _)) = &self.current else {
      return Err(FsmInitializationError::NotStarted);
    };
    let mut current = if self.entry.silent { FsmState::stay() } else { FsmState::goto(state.clone()) };
    current.timeout = self.entry.timeout;
    current.stop_reason = self.stop_reason.clone();
    let sender = context.sender();
    if self.make_transition(context, current, sender).map_err(FsmInitializationError::TransitionHandler)? {
      self.arm_selected_timeout(context)?;
    }
    Ok(())
  }

  /// Starts a timer that delivers `message` to the machine once, after
  /// `delay`, from outside a state function.
  ///
  /// Mirrors `FSM.startSingleTimer` (`FSM.scala:593`) called from the
  /// constructor of an FSM subclass, before or without `initialize()`, or
  /// from an actor that wraps the machine. The start reaches the system's
  /// scheduler at the call. Inside a state function or a transition handler,
  /// use the [`FsmView`](crate::kernel::actor::fsm::FsmView) the handler
  /// receives, whose
  /// [`start_single_timer`](crate::kernel::actor::fsm::FsmView::start_single_timer)
  /// says what a start and a cancel do.
  ///
  /// A timer outlives a constructor that fails after this call. Its message
  /// then goes to the dead letters.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal of the timer, in the cases
  /// [`FsmView::start_single_timer`](crate::kernel::actor::fsm::FsmView::start_single_timer)
  /// names.
  pub fn start_single_timer(&mut self, name: &str, message: Message, delay: Duration) -> Result<(), ScheduleError> {
    self.timers.get_mut().start(name, message, delay, FsmTimerMode::Single)
  }

  /// Starts a timer that delivers `message`, then again one `delay` after
  /// each delivery, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay` (`FSM.scala:553`). See
  /// [`start_single_timer`](Self::start_single_timer) for what the call does.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal when `delay` is zero, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_with_fixed_delay(
    &mut self,
    name: &str,
    message: Message,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.get_mut().start(name, message, delay, FsmTimerMode::FixedDelay)
  }

  /// Starts a timer that delivers `message` every `interval`, at a fixed
  /// rate, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`. See
  /// [`start_single_timer`](Self::start_single_timer) for what the call does.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal when `interval` is zero, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_at_fixed_rate(
    &mut self,
    name: &str,
    message: Message,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.get_mut().start(name, message, interval, FsmTimerMode::FixedRate)
  }

  /// Cancels the timer running under `name`, if any, from outside a state
  /// function.
  ///
  /// Mirrors `FSM.cancelTimer` (`FSM.scala:611`).
  pub fn cancel_timer(&mut self, name: &str) {
    self.timers.get_mut().cancel(name);
  }
}
