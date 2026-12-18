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

//! Pure decision for `FSM.makeTransition`.

/// Decision produced by the pure guard of `FSM.makeTransition`.
///
/// Mirrors `org.apache.pekko.actor.FSM.makeTransition` (Pekko v2.0.0
/// `FSM.scala` lines 874-914): a transition fails when there is no current
/// state or the target state is unregistered; a `goto` (including
/// `goto(currentState)`) runs `onTransition` and notifies listeners whereas
/// `stay` does not; every successful transition clears `nextStateData` and
/// any previously recorded stop reason.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FsmTransitionDecision {
  /// Whether the transition succeeds.
  pub moved: bool,
  /// Whether `onTransition` handlers run and live listeners receive `Transition`.
  pub reported: bool,
  /// Whether any previously recorded stop reason is cleared.
  pub clears_stop_reason: bool,
  /// Whether transient `nextStateData` is cleared once the transition finishes.
  pub clears_next_state_data: bool,
}

impl FsmTransitionDecision {
  /// Decides whether `make_transition` succeeds, reports the move, and clears
  /// transient transition and termination state.
  pub fn decide(has_current: bool, is_goto: bool, target_exists: bool, state_changed: bool) -> Self {
    if !has_current || !target_exists {
      return Self { moved: false, reported: false, clears_stop_reason: false, clears_next_state_data: false };
    }
    let reported = is_goto || state_changed;
    Self { moved: true, reported, clears_stop_reason: true, clears_next_state_data: true }
  }
}
