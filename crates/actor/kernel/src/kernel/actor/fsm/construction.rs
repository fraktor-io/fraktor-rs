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

//! What a finite state machine does while its constructor runs: the named
//! timers it starts and cancels there, and `initialize`.

use alloc::string::String;
use core::mem;
use core::time::Duration;

use crate::kernel::actor::fsm::named_timers::ConstructorCall;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmTimerMode;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

#[cfg(all(test, feature = "test-support"))]
#[path = "construction_test.rs"]
mod tests;

/// Snapshot of what `initialize()` captured at its call (`FSM.scala:690-701`):
/// the initial state, any data displaced by a subsequent `start_with`, the
/// number of transition handlers registered so far, and the state timeout
/// defined for the initial state at the call.
pub(super) struct InitialTransition<S, D> {
  pub(super) state: S,
  pub(super) data: Option<D>,
  pub(super) handler_count: usize,
  pub(super) timeout: Option<Duration>,
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Verifies the initial state and makes the machine report its move into
  /// it.
  ///
  /// Mirrors `FSM.initialize()` (`FSM.scala:690-701`), which runs
  /// `makeTransition(currentState)` at the call, inside the constructor or
  /// in `preStart` and `postRestart`. What the original decides at the call
  /// is decided here at the call: when the initial state has no state
  /// function, the machine records the failure `Next state ... does not
  /// exist` now, ends the named timers started before this call (a timer
  /// started after it stands, as in the original), and keeps the
  /// termination handler registered before this call as the one that hears
  /// the failure. A handler registered after this call never hears it, and
  /// since the reason stays recorded, the stop that follows does not call
  /// it either (`FSM.scala:933-946`).
  ///
  /// What needs the actor's context runs at the first point the machine has
  /// one: `pre_start` for a call in the constructor, and the next message or
  /// the stop for a call after the actor started (an actor that wraps the
  /// machine calls it from its own `pre_start`). That is the error log and
  /// the handler call of a failed initial state, and, for a present one, the
  /// transition from the initial state to itself, which the transition
  /// handlers and listeners hear.
  ///
  /// # Panics
  ///
  /// Panics when `start_with` was not called, as Pekko throws
  /// `IllegalStateException`. The panic happens while the recipe builds the
  /// actor, so the actor fails to start.
  pub fn initialize(&mut self) {
    assert!(self.current.is_some(), "You must call `startWith` before calling `initialize`");
    self.initialized = true;
    if self.started {
      // The initial transition runs again at the next point the machine
      // has a context, as `initialize()` in `preStart` runs it there.
      self.initial_transition_done = false;
    }
    let Some((state, _)) = self.current.as_ref() else {
      return;
    };
    if self.has_state(state) {
      let timeout = self.state_timeouts.iter().find(|(name, _)| name == state).and_then(|(_, timeout)| *timeout);
      self.initial_transition = Some(InitialTransition {
        state: state.clone(),
        data: None,
        handler_count: self.transition_handlers.len(),
        timeout,
      });
      return;
    }
    self.initial_transition = None;
    if self.stop_reason.is_some() {
      return;
    }
    self.stop_reason = Some(self.missing_state_reason(state));
    self.timers.get_mut().end_for_missing_initial_state();
    self.initial_termination = Some(self.termination_handler.take());
  }

  /// Starts a timer that delivers `message` to the machine once, after
  /// `delay`, from outside a state function.
  ///
  /// Mirrors `FSM.startSingleTimer` (`FSM.scala:593`) called from the
  /// constructor of an FSM subclass, before or without `initialize()`, or
  /// from an actor that wraps the machine. The recipe that builds a machine
  /// has no scheduler at hand, so a start in the constructor is carried out
  /// when the actor starts, in the same dispatch, and its delay counts from
  /// there. [`is_timer_active`](Self::is_timer_active) answers for it at
  /// once. Inside a state function or a transition handler, use the
  /// [`FsmView`](crate::kernel::actor::fsm::FsmView) the handler receives,
  /// whose [`start_single_timer`](crate::kernel::actor::fsm::FsmView::start_single_timer)
  /// says what a start and a cancel do.
  ///
  /// # Panics
  ///
  /// Panics when the scheduler refuses the timer, in the cases
  /// [`FsmView::start_single_timer`](crate::kernel::actor::fsm::FsmView::start_single_timer)
  /// names. A refused start of the constructor fails the start of the
  /// actor, as an exception in the original's constructor does.
  pub fn start_single_timer(&mut self, name: &str, message: Message, delay: Duration) {
    self.timers.get_mut().start(name, message, delay, FsmTimerMode::Single);
  }

  /// Starts a timer that delivers `message`, then again one `delay` after
  /// each delivery, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay` (`FSM.scala:553`). See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// starts.
  ///
  /// # Panics
  ///
  /// Panics when `delay` is zero, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_with_fixed_delay(&mut self, name: &str, message: Message, delay: Duration) {
    self.timers.get_mut().start(name, message, delay, FsmTimerMode::FixedDelay);
  }

  /// Starts a timer that delivers `message` every `interval`, at a fixed
  /// rate, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`. See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// starts.
  ///
  /// # Panics
  ///
  /// Panics when `interval` is zero, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_at_fixed_rate(&mut self, name: &str, message: Message, interval: Duration) {
    self.timers.get_mut().start(name, message, interval, FsmTimerMode::FixedRate);
  }

  /// Cancels the timer running under `name`, if any, from outside a state
  /// function.
  ///
  /// Mirrors `FSM.cancelTimer` (`FSM.scala:611`).
  /// [`is_timer_active`](Self::is_timer_active) answers for it at once.
  pub fn cancel_timer(&mut self, name: &str) {
    self.timers.get_mut().cancel(name);
  }

  /// Runs the transition an `initialize` after the start left for the
  /// actor's context.
  pub(super) fn run_deferred(&mut self, context: &mut ActorContext<'_>) {
    if !self.initial_transition_done {
      self.run_initial_transition(context);
    }
  }

  /// Carries out, once the actor has a context, what the constructor asked
  /// of the timers, in its order, with the error log and the handler call of
  /// an initial state `initialize` found missing. Returns whether
  /// `initialize` found the state missing, in which case the initial
  /// transition does not run.
  ///
  /// # Panics
  ///
  /// Panics when the scheduler refuses a timer, as Pekko's `startTimer`
  /// throws in the constructor. The calls before the refused one have taken
  /// effect and the calls after it never happen.
  pub(super) fn start_constructed(&mut self, context: &mut ActorContext<'_>) -> bool {
    let mut failed = false;
    for call in self.timers.get_mut().connect(context.fsm_timer_port()) {
      match call {
        | ConstructorCall::Start { name, message, delay, mode } => {
          self.timers.get_mut().start(&name, message, delay, mode);
        },
        | ConstructorCall::Cancel { name } => self.timers.get_mut().cancel(&name),
        | ConstructorCall::MissingInitialState => {
          self.timers.get_mut().cancel_all();
          failed = self.report_initial_failure(context);
        },
      }
    }
    // `initialize` after the start leaves its failure for this point too.
    failed || self.report_initial_failure(context)
  }

  /// Publishes the error and calls the handler `initialize` kept for an
  /// initial state it found missing, and returns whether it did.
  fn report_initial_failure(&mut self, context: &mut ActorContext<'_>) -> bool {
    let Some(handler_at_initialize) = self.initial_termination.take() else {
      return false;
    };
    let message = match &self.stop_reason {
      | Some(FsmStopReason::Failure(cause)) => cause.downcast_ref::<String>().cloned(),
      | _ => None,
    };
    if let Some(message) = message {
      context.publish_error(&message);
    }
    // `terminate` cancels the state timer: one an earlier initial
    // transition armed, when `initialize` ran after the start, never
    // reaches the state with no state function, and its mark already in the
    // mailbox no longer matches the generation.
    self.cancel_state_timer_with_context(context);
    let registered_later = mem::replace(&mut self.termination_handler, handler_at_initialize);
    if let (Some(handler), Some(reason), Some((state, data))) =
      (self.termination_handler.as_mut(), self.stop_reason.as_ref(), self.current.as_ref())
    {
      handler(context, reason, state, data);
    }
    // The handler the machine keeps is the last one registered, as
    // `onTermination` overwrites: one registered after `initialize`
    // replaces the one that heard the failure.
    if registered_later.is_some() {
      let replaced = mem::replace(&mut self.termination_handler, registered_later);
      drop(replaced);
    }
    true
  }
}
