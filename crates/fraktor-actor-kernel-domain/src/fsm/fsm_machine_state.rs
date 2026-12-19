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

//! Key-indexed pure state machine for FSM termination and transition rules.

use crate::fsm::FsmStopKind;
use crate::fsm::FsmTerminationDecision;
use crate::fsm::FsmTransitionDecision;

#[cfg(test)]
#[path = "fsm_machine_state_test.rs"]
mod tests;

/// Pure key-indexed state of an FSM for termination and transition judgments.
///
/// State names and data values are represented by `u32` keys so the whole
/// transition and termination contract can be translated to Lean 4 with
/// Charon and Aeneas without `String` or heap allocation.
///
/// Mirrors `org.apache.pekko.actor.FSM` (`makeTransition` and `terminate`,
/// Pekko v2.0.0 `FSM.scala` lines 679-680, 719-725, 874-946).
#[derive(Clone, Copy)]
pub struct FsmMachineState {
  /// Current state key.
  pub state: u32,
  /// Current state data key.
  pub data: u32,
  /// Active recorded stop reason, cleared by every successful transition.
  pub stop_reason: Option<FsmStopKind>,
  /// Transient `nextStateData`, cleared to `None` after every transition.
  pub next_state_data: Option<u32>,
  /// Whether the FSM actor is still running.
  pub alive: bool,
  /// Total number of termination handler invocations.
  pub handler_calls: u32,
  /// Termination handler invocations since `stop_reason` was last cleared.
  pub since_clear: u32,
  /// Reason passed to the most recent termination handler invocation.
  pub last_handler_reason: Option<FsmStopKind>,
  /// State key passed to the most recent termination handler invocation.
  pub last_handler_state: u32,
  /// Data key passed to the most recent termination handler invocation.
  pub last_handler_data: u32,
  /// Requested stopping reason for the active recorded reason.
  pub last_stop_arg_reason: Option<FsmStopKind>,
  /// Requested stopping state key for the active recorded reason.
  pub last_stop_arg_state: u32,
  /// Requested stopping data key for the active recorded reason.
  pub last_stop_arg_data: u32,
  /// Source state key of the last reported transition.
  pub last_from: u32,
  /// Target state key of the last reported transition.
  pub last_to: u32,
  /// Previous data key observed by `onTransition` on the last reported move.
  pub transition_prev_data: u32,
  /// Next data key observed by `onTransition` on the last reported move.
  pub transition_next_data: u32,
  /// Whether the last transition step reported to `onTransition` and listeners.
  pub notified_on_last_step: bool,
  /// Whether the last transition step was a `stay`.
  pub stayed_on_last_step: bool,
}

impl FsmMachineState {
  /// Creates a running machine in `initial_state` with `initial_data`.
  pub fn new(initial_state: u32, initial_data: u32) -> Self {
    Self {
      state: initial_state,
      data: initial_data,
      stop_reason: None,
      next_state_data: None,
      alive: true,
      handler_calls: 0,
      since_clear: 0,
      last_handler_reason: None,
      last_handler_state: 0,
      last_handler_data: 0,
      last_stop_arg_reason: None,
      last_stop_arg_state: 0,
      last_stop_arg_data: 0,
      last_from: initial_state,
      last_to: initial_state,
      transition_prev_data: initial_data,
      transition_next_data: initial_data,
      notified_on_last_step: false,
      stayed_on_last_step: false,
    }
  }

  /// Applies `FSM.terminate` to the pure state using [`FsmTerminationDecision`].
  pub fn terminate(
    &mut self,
    reason: FsmStopKind,
    target: Option<u32>,
    data: Option<u32>,
    keeps_running: bool,
  ) -> FsmTerminationDecision {
    let decision =
      FsmTerminationDecision::decide(self.stop_reason.is_some(), self.alive, target.is_some(), data.is_some());
    if !decision.proceed {
      self.alive = keeps_running;
      return decision;
    }
    self.stop_reason = Some(reason);
    let next_state = match target {
      | Some(s) => s,
      | None => self.state,
    };
    let next_data = match data {
      | Some(d) => d,
      | None => self.data,
    };
    if decision.invoke_handler {
      self.state = next_state;
      self.data = next_data;
      self.handler_calls = self.handler_calls.saturating_add(1);
      self.since_clear = self.since_clear.saturating_add(1);
      self.last_handler_reason = Some(reason);
      self.last_handler_state = self.state;
      self.last_handler_data = self.data;
      self.last_stop_arg_reason = Some(reason);
      self.last_stop_arg_state = next_state;
      self.last_stop_arg_data = next_data;
    }
    self.alive = keeps_running;
    decision
  }

  /// Applies `FSM.makeTransition` to the pure state using [`FsmTransitionDecision`].
  pub fn make_transition(
    &mut self,
    target: Option<u32>,
    data: Option<u32>,
    target_exists: bool,
  ) -> FsmTransitionDecision {
    let is_goto = target.is_some();
    let next_state = match target {
      | Some(s) => s,
      | None => self.state,
    };
    let state_changed = self.state != next_state;
    let decision = FsmTransitionDecision::decide(self.alive, is_goto, target_exists, state_changed);
    if !decision.moved {
      return decision;
    }
    let next_data = match data {
      | Some(d) => d,
      | None => self.data,
    };
    if decision.reported {
      self.last_from = self.state;
      self.last_to = next_state;
      self.transition_prev_data = self.data;
      self.transition_next_data = next_data;
      self.notified_on_last_step = true;
      self.stayed_on_last_step = false;
    } else {
      self.notified_on_last_step = false;
      self.stayed_on_last_step = true;
    }
    self.state = next_state;
    self.data = next_data;
    if decision.clears_next_state_data {
      self.next_state_data = None;
    }
    if decision.clears_stop_reason {
      self.stop_reason = None;
      self.since_clear = 0;
      self.last_stop_arg_reason = None;
    }
    decision
  }
}
