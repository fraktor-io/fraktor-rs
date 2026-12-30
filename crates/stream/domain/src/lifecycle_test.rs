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

use super::{
  AddedFollowUps, CancelCauseKind, CancellationStrategyKind, EmittingLifecycleState, FollowUpsTail, ShutdownCounter,
  StageOutcome, TakeWhileStep,
};

#[test]
fn explicit_cancellation_strategy_overrides_the_cause() {
  for cause in [CancelCauseKind::NoMoreElementsNeeded, CancelCauseKind::StageWasCompleted, CancelCauseKind::Failure] {
    assert_eq!(CancellationStrategyKind::CompleteStage.resolve(cause), StageOutcome::Complete);
    assert_eq!(CancellationStrategyKind::FailStage.resolve(cause), StageOutcome::Fail);
  }
}

#[test]
fn propagate_failure_distinguishes_normal_cancellation_from_failure() {
  let strategy = CancellationStrategyKind::PropagateFailure;

  assert_eq!(strategy.resolve(CancelCauseKind::NoMoreElementsNeeded), StageOutcome::Complete);
  assert_eq!(strategy.resolve(CancelCauseKind::StageWasCompleted), StageOutcome::Complete);
  assert_eq!(strategy.resolve(CancelCauseKind::Failure), StageOutcome::Fail);
}

#[test]
fn completion_waits_for_a_suspended_emission_to_flush() {
  let emitting = EmittingLifecycleState::default().start_emitting().unwrap();
  assert_eq!(emitting.start_emitting(), None);
  let deferred = emitting.on_complete_stage();
  assert!(deferred.pending_emit);
  assert!(deferred.deferred_complete);
  assert!(!deferred.out_closed);

  let closed = deferred.on_flush_emit();
  assert!(!closed.pending_emit);
  assert!(!closed.deferred_complete);
  assert!(closed.out_closed);
  assert!(!closed.out_failed);
  assert_eq!(closed.start_emitting(), None);
}

#[test]
fn flushing_an_emission_without_completion_leaves_the_outlet_open() {
  let open = EmittingLifecycleState::new();
  assert_eq!(open.on_flush_emit(), open);

  let flushed = open.start_emitting().unwrap().on_flush_emit();
  assert_eq!(flushed, open);
  assert!(flushed.start_emitting().is_some());
}

#[test]
fn completion_closes_an_idle_outlet_and_late_failure_keeps_the_completion() {
  let closed = EmittingLifecycleState::new().on_complete_stage();

  assert!(closed.out_closed);
  assert!(!closed.out_failed);
  assert_eq!(closed.start_emitting(), None);
  assert_eq!(closed.on_fail_stage(), closed);
}

#[test]
fn failure_aborts_a_suspended_emission_and_its_deferred_completion() {
  let deferred = EmittingLifecycleState::new().start_emitting().unwrap().on_complete_stage();
  let failed = deferred.on_fail_stage();

  assert!(failed.out_closed);
  assert!(failed.out_failed);
  assert!(!failed.pending_emit);
  assert!(!failed.deferred_complete);
  assert_eq!(failed.on_flush_emit(), failed);
  assert_eq!(failed.on_complete_stage(), failed);
  assert_eq!(failed.start_emitting(), None);
}

#[test]
fn only_closing_the_last_connection_schedules_finalization() {
  let counter = ShutdownCounter::new(2);
  let (counter, finalize) = counter.complete_connection();
  assert!(!finalize);
  assert_eq!(counter.active_ports, 1);
  assert!(!counter.is_completed());

  let (counter, finalize) = counter.complete_connection();
  assert!(finalize);
  assert_eq!(counter.active_ports, 0);
  assert!(counter.is_completed());
  assert_eq!(counter.complete_connection(), (counter, false));
}

#[test]
fn keep_going_defers_finalization_until_disabled_with_no_open_ports() {
  let (counter, finalize) = ShutdownCounter::new(1).set_keep_going(true);
  assert!(!finalize);
  let (counter, finalize) = counter.complete_connection();
  assert!(!finalize);
  assert_eq!(counter.active_ports, 0);
  assert!(!counter.is_completed());

  let (counter, finalize) = counter.set_keep_going(false);
  assert!(finalize);
  assert!(counter.is_completed());
  assert_eq!(counter.set_keep_going(false), (counter, false));
}

#[test]
fn keep_going_can_be_toggled_without_rescheduling_finalization() {
  let empty = ShutdownCounter::new(0);
  assert!(empty.is_completed());
  assert_eq!(empty.complete_connection(), (empty, false));
  let (waiting, finalize) = empty.set_keep_going(true);
  assert!(!finalize);
  assert!(!waiting.is_completed());
  assert_eq!(waiting.set_keep_going(true), (waiting, false));

  let (active, _) = ShutdownCounter::new(1).set_keep_going(true);
  let (active, finalize) = active.set_keep_going(false);
  assert!(!finalize);
  assert!(!active.is_completed());
  assert!(active.complete_connection().1);
}

#[test]
fn maximum_shutdown_count_decrements_without_triggering_finalization() {
  let (counter, finalize) = ShutdownCounter::new(u32::MAX).complete_connection();

  assert_eq!(counter.active_ports, u32::MAX - 1);
  assert!(!finalize);
  assert!(!counter.is_completed());
}

#[test]
fn a_follow_up_replaces_what_hangs_behind_the_tail() {
  let first = FollowUpsTail::new().add(0, 3);
  assert_eq!(first, AddedFollowUps { kept: 0, joins: true, tail: FollowUpsTail::Queued { behind: 2 } });
  let second = first.tail.add(4, 1);
  assert_eq!(second, AddedFollowUps { kept: 2, joins: true, tail: FollowUpsTail::new() });
}

#[test]
fn a_follow_up_behind_a_tail_that_is_gone_is_lost() {
  let chained = FollowUpsTail::Queued { behind: 2 };
  assert_eq!(chained.dequeue(3), chained);
  assert_eq!(chained.dequeue(2), FollowUpsTail::Gone);
  assert_eq!(FollowUpsTail::Gone.dequeue(2), FollowUpsTail::Gone);
  assert_eq!(FollowUpsTail::Gone.add(1, 1), AddedFollowUps { kept: 1, joins: false, tail: FollowUpsTail::Gone });
  assert_eq!(FollowUpsTail::Gone.add(0, 1), FollowUpsTail::new().add(0, 1));
}

#[test]
fn take_while_ends_at_a_refused_element_and_emits_it_only_if_inclusive() {
  for inclusive in [false, true] {
    assert_eq!(TakeWhileStep::of(true, inclusive), TakeWhileStep::Emit);
  }
  assert_eq!(TakeWhileStep::of(false, true), TakeWhileStep::EmitAndComplete);
  assert_eq!(TakeWhileStep::of(false, false), TakeWhileStep::Complete);
}
