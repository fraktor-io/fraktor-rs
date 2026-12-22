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
use alloc::vec::Vec;
use core::time::Duration;

use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::fsm::timer_mark::FsmTimerMode;
use crate::kernel::actor::fsm::view::{check_named_delay, check_named_period, note_setting, FsmTimerEntry, FsmTimerOp};
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

#[cfg(all(test, feature = "test-support"))]
#[path = "construction_test.rs"]
mod tests;

/// Snapshot of what `initialize()` captured at its call (`FSM.scala:690-701`):
/// the initial state, any data displaced by a subsequent `start_with`, the
/// number of transition handlers registered so far, and the state timeout
/// defined for the initial state at the call.
use core::mem;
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
    let reason = self.missing_state_reason(state);
    // `terminate` ends every timer that runs at this call. The table is
    // emptied now; the operations queued so far are marked as ended, and a
    // cancel follows for each timer that already reached the executor. The
    // values are dropped after the lock is released.
    let (ended, mark) = self.timer_state.with(|timers| {
      let ended: Vec<(String, FsmTimerEntry)> = mem::take(&mut timers.timers);
      let mark = timers.pending_ops.len();
      for (name, _) in &ended {
        timers.pending_ops.push(FsmTimerOp::Cancel { name: name.clone() });
      }
      (ended, mark)
    });
    drop(ended);
    self.stop_reason = Some(reason);
    self.initial_failure_mark = Some(mark);
    self.initial_termination = Some(self.termination_handler.take());
  }

  /// Starts a timer that delivers `message` to the machine once, after
  /// `delay`, from outside a state function.
  ///
  /// Mirrors `FSM.startSingleTimer` (`FSM.scala:593`) called from the
  /// constructor of an FSM subclass, before or without `initialize()`.
  /// The table answers [`is_timer_active`](Self::is_timer_active) at once;
  /// the timer reaches the executor when the actor starts, in the same
  /// dispatch as the constructor, so its delay counts from there. Called
  /// while the actor runs, from an actor that wraps the machine, it reaches
  /// the executor at the next message the machine receives, whatever it is,
  /// or at the stop. Inside a
  /// state function or a transition handler, use the
  /// [`FsmView`](crate::kernel::actor::fsm::FsmView) the handler receives,
  /// whose starts reach the executor when the handler returns.
  ///
  /// # Panics
  ///
  /// Panics when `delay` is over the limit of the scheduler's tick, as
  /// Pekko's scheduler rejects it when the timer is armed. A machine that
  /// has not started yet does not know the tick, so the check runs when
  /// the actor starts, which fails the start as the original's constructor
  /// fails.
  pub fn start_single_timer(&mut self, name: &str, message: Message, delay: Duration) {
    self.start_named_timer(name, message, delay, FsmTimerMode::Single);
  }

  /// Starts a timer that delivers `message`, then again one `delay` after
  /// each delivery, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay` (`FSM.scala:553`). See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// reaches the executor.
  ///
  /// # Panics
  ///
  /// Panics at the call when `delay` is zero, and when the actor starts
  /// when `delay` is over the scheduler's limit.
  pub fn start_timer_with_fixed_delay(&mut self, name: &str, message: Message, delay: Duration) {
    self.start_named_timer(name, message, delay, FsmTimerMode::FixedDelay);
  }

  /// Starts a timer that delivers `message` every `interval`, at a fixed
  /// rate, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`. See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// reaches the executor.
  ///
  /// # Panics
  ///
  /// Panics at the call when `interval` is zero, and when the actor
  /// starts when `interval` is over the scheduler's limit.
  pub fn start_timer_at_fixed_rate(&mut self, name: &str, message: Message, interval: Duration) {
    self.start_named_timer(name, message, interval, FsmTimerMode::FixedRate);
  }

  /// Cancels the timer running under `name`, if any, from outside a state
  /// function.
  ///
  /// Mirrors `FSM.cancelTimer` (`FSM.scala:611`). The table answers
  /// [`is_timer_active`](Self::is_timer_active) at once.
  pub fn cancel_timer(&mut self, name: &str) {
    self.timer_state.with(|timers| timers.cancel(name));
  }

  fn start_named_timer(&mut self, name: &str, message: Message, delay: Duration, mode: FsmTimerMode) {
    note_setting(&self.timer_state, name, &message, delay, mode);
    let timers = Some(self.timer_state.clone());
    if mode != FsmTimerMode::Single {
      check_named_period(&timers, name, delay);
    }
    if let Some(tick_duration) = self.tick_duration {
      check_named_delay(&timers, name, delay, tick_duration);
    }
    self.timer_state.with(|state| state.start(name, message, delay, mode, None));
  }

  /// Runs what the machine's own methods left for the actor's context when
  /// it was not at hand: an `initialize` after the start, and the timer
  /// operations queued outside a handler.
  pub(super) fn run_deferred(&mut self, context: &mut ActorContext<'_>) {
    if !self.initial_transition_done {
      self.run_initial_transition(context);
    }
    self.flush_timer_ops(context);
  }

  /// Runs, once the actor has a context, what the constructor left for it,
  /// in the order the constructor did it: the executor rows of the timers it
  /// started, the error log and the handler call of an initial state
  /// `initialize` found missing, and the delay check. Returns whether
  /// `initialize` found the state missing, in which case the initial
  /// transition does not run.
  ///
  /// # Panics
  ///
  /// Panics with the scheduler's text when the constructor started a timer
  /// over the limit of the tick, as Pekko's `startTimer` throws at that
  /// call: the timers started before it reach the executor and the start
  /// fails, and when `initialize` found the state missing before that call,
  /// its handler has been called first.
  pub(super) fn start_constructed(&mut self, context: &mut ActorContext<'_>) -> bool {
    let tick_duration = context.scheduler_tick_duration();
    self.tick_duration = Some(tick_duration);
    let mark = self.initial_failure_mark.take();
    let over_limit: Option<(usize, String)> = self.timer_state.with(|timers| {
      timers.pending_ops.iter().enumerate().find_map(|(index, op)| match op {
        | FsmTimerOp::Start { delay, .. } => check_max_delay(tick_duration, *delay).err().map(|text| (index, text)),
        | _ => None,
      })
    });
    if let Some((index, text)) = &over_limit {
      if mark.is_none_or(|mark| *index < mark) {
        // The constructor failed before `initialize` ran: no handler hears
        // it, and the failure that `initialize` recorded never happened.
        self.initial_termination = None;
        self.keep_pending_before(*index);
        self.flush_timer_ops(context);
        panic!("{text}");
      }
    }
    let mut ended_starts = 0;
    if let Some(mark) = mark {
      // The timers started before `initialize` were ended by it, so their
      // starts are dropped. A cancel queued before it stays, in its order:
      // it takes back a reservation that already reached the executor, as
      // Pekko's `cancelTimer` cancels it at its call.
      let ended: Vec<FsmTimerOp> = self.timer_state.with(|timers| {
        let before: Vec<FsmTimerOp> = timers.pending_ops.drain(..mark).collect();
        let (starts, kept): (Vec<FsmTimerOp>, Vec<FsmTimerOp>) =
          before.into_iter().partition(|op| matches!(op, FsmTimerOp::Start { .. }));
        let after = mem::replace(&mut timers.pending_ops, kept);
        timers.pending_ops.extend(after);
        starts
      });
      ended_starts = ended.len();
      drop(ended);
    }
    let failed = self.report_initial_failure(context);
    if let Some((index, text)) = over_limit {
      self.keep_pending_before(index - ended_starts);
      self.flush_timer_ops(context);
      panic!("{text}");
    }
    self.flush_timer_ops(context);
    failed
  }

  /// Keeps the first `count` queued operations and drops the rest, with the
  /// table entries only the dropped starts made, as the calls from a
  /// rejected start on never happened.
  fn keep_pending_before(&mut self, count: usize) {
    let dropped = self.timer_state.with(|timers| {
      let dropped_ops: Vec<FsmTimerOp> = timers.pending_ops.drain(count..).collect();
      let kept: Vec<u64> = timers
        .pending_ops
        .iter()
        .filter_map(|op| match op {
          | FsmTimerOp::Start { generation, .. } => Some(*generation),
          | _ => None,
        })
        .collect();
      let mut dropped_entries = Vec::new();
      let mut index = 0;
      while index < timers.timers.len() {
        if kept.contains(&timers.timers[index].1.generation) {
          index += 1;
        } else {
          dropped_entries.push(timers.timers.remove(index));
        }
      }
      (dropped_ops, dropped_entries)
    });
    drop(dropped);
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
