// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`SupervisorStrategy`](super::SupervisorStrategy).

use alloc::format;
use alloc::sync::Arc;
use core::{error::Error, fmt, time::Duration};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::ActorKind;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::actor::supervision::RestartLimit;
use crate::kernel::actor::supervision::RestartWindow;
use crate::kernel::actor::supervision::SupervisionContext;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::executor::FunctionBoundary;
use fraktor_actor_domain::supervision::RestartHistory;

impl SupervisorStrategy {
  fn decide_for_child(&self, child: &ActorRef, cause: &FailureCause) -> Directive {
    self.decide_for_child_with_context(SupervisionContext::new(false, ActorKind::Classic), child, cause)
  }
}

/// Builds a handle the decider tests pass in place of a failing child.
use core::hint;
fn cause_of(kind: FailureKind) -> FailureCause {
  FailureCause::thrown(kind, None, None)
}

fn child_ref(name: &str) -> ActorRef {
  let path = ActorPath::from_string(&format!("pekko://test/user/{name}")).expect("the test path is valid");
  next_actor_ref(path, Arc::new(FunctionBoundary::ignoring()))
}

#[test]
fn one_for_one_restarts_while_the_retries_last_and_stops_after() {
  let strategy = SupervisorStrategy::one_for_one(3);

  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Restart);
  let (limit, window) = strategy.restart_permission().expect("a finite one-for-one checks the history");
  assert!(window.is_none());
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(!history.request_permission(limit, window, Duration::ZERO));
  assert_eq!(history.count(), 4);
}

#[test]
fn one_for_one_stops_when_the_maximum_is_zero() {
  let strategy = SupervisorStrategy::one_for_one(0);

  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Restart);
  let (limit, window) = strategy.restart_permission().expect("a zero-limit one-for-one checks the history");
  assert!(window.is_none());
  let mut history = RestartHistory::new();
  assert!(!history.request_permission(limit, window, Duration::ZERO));
  assert_eq!(history.count(), 0);
}

#[test]
fn one_for_one_stops_an_initialization_failure_by_default() {
  let strategy = SupervisorStrategy::one_for_one(3);

  assert_eq!(strategy.decide(FailureKind::Initialization), Directive::Stop);
}

#[test]
fn one_for_one_restarting_initialization_failures_restarts_a_failed_start() {
  let strategy = SupervisorStrategy::one_for_one_restarting_initialization_failures(3);

  assert_eq!(strategy.decide(FailureKind::Initialization), Directive::Restart);
  let (limit, window) = strategy.restart_permission().expect("a finite one-for-one checks the history");
  assert!(window.is_none());
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(!history.request_permission(limit, window, Duration::ZERO));
  assert_eq!(history.count(), 4);
}

#[test]
fn one_for_one_restarts_a_kill_while_the_retries_last() {
  let strategy = SupervisorStrategy::one_for_one(3);

  assert_eq!(strategy.decide(FailureKind::Killed), Directive::Restart);
  let (limit, window) = strategy.restart_permission().expect("a finite one-for-one checks the history");
  assert!(window.is_none());
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(!history.request_permission(limit, window, Duration::ZERO));
  assert_eq!(history.count(), 4);
}

#[test]
fn default_strategy_restarts_a_message_failure_without_a_limit() {
  let strategy = SupervisorStrategy::default_strategy();

  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Restart);
  assert!(strategy.restart_permission().is_none());
}

#[test]
fn default_strategy_stops_an_initialization_failure() {
  let strategy = SupervisorStrategy::default_strategy();

  assert_eq!(strategy.decide(FailureKind::Initialization), Directive::Stop);
}

#[test]
fn default_strategy_stops_a_kill() {
  let strategy = SupervisorStrategy::default_strategy();

  assert_eq!(strategy.decide(FailureKind::Killed), Directive::Stop);
}

#[test]
fn default_strategy_stops_a_death_pact() {
  let strategy = SupervisorStrategy::default_strategy();

  assert_eq!(strategy.decide(FailureKind::DeathPact), Directive::Stop);
}

#[test]
fn stopping_strategy_stops() {
  let strategy = SupervisorStrategy::stopping_strategy();

  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Stop);
}

// Pekko's defaultDecider stops ActorInitializationException (and its
// PostRestartException), ActorKilledException and DeathPactException, and
// restarts any other Exception (FaultHandling.scala:218-223).
#[test]
fn the_default_decider_stops_the_lifecycle_failures_and_restarts_the_rest() {
  let child = child_ref("child");

  for (kind, expected) in [
    (FailureKind::Initialization, Directive::Stop),
    (FailureKind::Killed, Directive::Stop),
    (FailureKind::PostRestart, Directive::Stop),
    (FailureKind::DeathPact, Directive::Stop),
    (FailureKind::MessageHandling, Directive::Restart),
  ] {
    assert_eq!(SupervisorStrategy::default_decider(&child, &cause_of(kind)), expected, "{kind:?}");
  }
}

// Pekko's defaultDecider, stoppingDecider and makeDecider(List(classOf[Exception]))
// match only an `Exception`; any other cause escalates (FaultHandling.scala:218-223,
// :238-241, :259-261, :308, :371).
#[test]
fn a_failure_that_is_not_an_exception_escalates_under_the_strategies_that_match_exceptions() {
  let child = child_ref("child");

  assert_eq!(SupervisorStrategy::default_decider(&child, &cause_of(FailureKind::NonException)), Directive::Escalate);
  assert_eq!(SupervisorStrategy::default_strategy().decide(FailureKind::NonException), Directive::Escalate);
  assert_eq!(SupervisorStrategy::stopping_strategy().decide(FailureKind::NonException), Directive::Escalate);
  let all_for_one = SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded);
  assert_eq!(all_for_one.decide_for_child(&child, &cause_of(FailureKind::NonException)), Directive::Escalate);
  assert_eq!(all_for_one.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
}

#[test]
fn a_decider_sees_the_failing_child() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(|failing, _failure| {
    if failing.path().name() == "child" {
      Directive::Stop
    } else {
      Directive::Restart
    }
  });

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Stop);
}

#[test]
fn a_decider_decides_an_initialization_failure() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(|_failing, failure| {
    if failure.kind() == FailureKind::Initialization {
      Directive::Restart
    } else {
      Directive::Stop
    }
  });

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::Initialization)), Directive::Restart);
}

#[test]
fn one_for_one_stops_a_decider_restart_after_the_retry_limit() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_failing, _failure| Directive::Restart);

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
  let (limit, window) = strategy.restart_permission().expect("a finite one-for-one checks the history");
  assert!(window.is_none());
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO));
  assert!(!history.request_permission(limit, window, Duration::ZERO));
  assert_eq!(history.count(), 2);
}

#[test]
fn restart_always_keeps_a_decider_restart_without_a_limit() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::default_strategy().with_decider(|_failing, _failure| Directive::Restart);

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
  assert!(strategy.restart_permission().is_none());
}

#[test]
fn dropping_a_strategy_releases_its_decider_capture() {
  let captured = Arc::new(Directive::Stop);
  let weak = Arc::downgrade(&captured);
  {
    let _strategy = SupervisorStrategy::one_for_one(3).with_decider(move |_, _| *captured);
    assert!(weak.upgrade().is_some(), "the decider must retain its capture while the strategy lives");
  }
  assert!(weak.upgrade().is_none(), "dropping the only strategy must release the decider capture");
}

#[test]
fn a_cloned_strategy_retains_the_decider_capture_until_the_last_drop() {
  let captured = Arc::new(Directive::Stop);
  let weak = Arc::downgrade(&captured);
  {
    let _cloned = {
      let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |_, _| *captured);
      let cloned = strategy.clone();
      assert!(weak.upgrade().is_some(), "the strategies must retain the decider capture");
      drop(strategy);
      cloned
    };
    assert!(weak.upgrade().is_some(), "the remaining clone must retain the decider capture");
  }
  assert!(weak.upgrade().is_none(), "dropping the last clone must release the decider capture");
}

#[test]
fn dropping_a_strategy_releases_its_child_terminated_capture() {
  let captured = Arc::new(());
  let weak = Arc::downgrade(&captured);
  {
    let _strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(move |_, _, _| {
      hint::black_box(&captured);
    });
    assert!(weak.upgrade().is_some(), "the hook must retain its capture while the strategy lives");
  }
  assert!(weak.upgrade().is_none(), "dropping the only strategy must release the child-terminated capture");
}

#[test]
fn a_cloned_strategy_retains_the_child_terminated_capture_until_the_last_drop() {
  let captured = Arc::new(());
  let weak = Arc::downgrade(&captured);
  {
    let _cloned = {
      let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(move |_, _, _| {
        hint::black_box(&captured);
      });
      let cloned = strategy.clone();
      assert!(weak.upgrade().is_some(), "the strategies must retain the child-terminated capture");
      drop(strategy);
      cloned
    };
    assert!(weak.upgrade().is_some(), "the remaining clone must retain the child-terminated capture");
  }
  assert!(weak.upgrade().is_none(), "dropping the last clone must release the child-terminated capture");
}

#[test]
fn a_cloned_strategy_preserves_the_decider_and_retry_limit() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, failure| match failure.kind() {
    | FailureKind::Initialization | FailureKind::DeathPact | FailureKind::PostRestart => Directive::Stop,
    | FailureKind::MessageHandling | FailureKind::Killed => Directive::Restart,
    | FailureKind::NonException => Directive::Escalate,
  });
  let cloned = strategy.clone();

  for (failure, expected) in [
    (FailureKind::Initialization, Directive::Stop),
    (FailureKind::DeathPact, Directive::Stop),
    (FailureKind::PostRestart, Directive::Stop),
    (FailureKind::MessageHandling, Directive::Restart),
    (FailureKind::Killed, Directive::Restart),
    (FailureKind::NonException, Directive::Escalate),
  ] {
    assert_eq!(strategy.decide_for_child(&child, &cause_of(failure)), expected);
    assert_eq!(cloned.decide_for_child(&child, &cause_of(failure)), expected);
  }
  for checked in [&strategy, &cloned] {
    let (limit, window) = checked.restart_permission().expect("a finite one-for-one checks the history");
    assert!(window.is_none());
    let mut history = RestartHistory::new();
    assert!(history.request_permission(limit, window, Duration::ZERO));
    assert!(!history.request_permission(limit, window, Duration::ZERO));
    assert_eq!(history.count(), 2);
  }
}

#[test]
fn one_for_one_without_a_maximum_and_no_window_restarts_without_a_limit() {
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded);

  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Restart);
  assert!(strategy.restart_permission().is_none(), "unlimited without window does not check the history");
}

#[test]
fn one_for_one_without_a_maximum_still_stops_an_initialization_failure() {
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded);

  assert_eq!(strategy.decide(FailureKind::Initialization), Directive::Stop);
}

#[test]
fn one_for_one_with_a_finite_window_defers_the_limit_to_the_history() {
  let child = child_ref("child");
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::new(2),
    RestartWindow::Within(Duration::from_millis(500)),
  )
  .with_decider(|_, _| Directive::Restart);

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
  assert_eq!(strategy.decide(FailureKind::MessageHandling), Directive::Restart);
}

#[test]
fn one_for_one_finite_window_reports_its_limit_and_window() {
  let window = Duration::from_secs(1);
  let finite = SupervisorStrategy::one_for_one_with_window(RestartLimit::new(2), RestartWindow::Within(window));
  let finite_permission = finite.restart_permission().expect("a finite window is checked against the history");
  assert!(finite_permission.0.permits(2));
  assert!(!finite_permission.0.permits(3));
  assert_eq!(finite_permission.1, Some(window));

  // An omitted maximum with a finite window resolves to one restart per window.
  let unspecified =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Within(window));
  let unspecified_permission =
    unspecified.restart_permission().expect("a finite window is checked against the history");
  assert!(unspecified_permission.0.permits(1));
  assert!(!unspecified_permission.0.permits(2), "the omitted maximum defaults to one inside the window");
  assert_eq!(unspecified_permission.1, Some(window));
}

#[test]
fn all_for_one_without_a_maximum_and_no_window_defers_no_history_check() {
  let strategy = SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded);

  assert!(strategy.restart_permission().is_none(), "omitted limit without window skips history tracking");
}

#[test]
fn all_for_one_finite_window_without_a_maximum_defaults_to_one_restart_per_window() {
  let window = Duration::from_secs(1);
  let strategy = SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Within(window));
  let (limit, reported_window) = strategy.restart_permission().expect("a finite window is checked against the history");

  assert!(limit.permits(1));
  assert!(!limit.permits(2), "the omitted maximum defaults to one inside the window");
  assert_eq!(reported_window, Some(window));
}

const PEKKO_MAX_WINDOW_MILLIS: u64 = i32::MAX as u64;
const THIRTY_DAYS: Duration = Duration::from_secs(30 * 24 * 60 * 60);

fn windowed_strategies(window: RestartWindow) -> [(&'static str, SupervisorStrategy); 4] {
  [
    ("one_for_one(1)", SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), window)),
    ("one_for_one(unlimited)", SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), window)),
    ("all_for_one(1)", SupervisorStrategy::all_for_one(1, window)),
    ("all_for_one(unlimited)", SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), window)),
  ]
}

fn assert_window_pipeline_denies_at_boundary(strategy: &SupervisorStrategy, boundary: Duration, label: &str) {
  let (limit, window) = strategy.restart_permission().expect("a finite window is checked against the history");
  assert!(window.is_some(), "{label}: finite window must stay Some");
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO), "{label}: first restart at t=0 is permitted");
  assert!(
    !history.request_permission(limit, window, boundary),
    "{label}: second restart on inclusive boundary {boundary:?} is denied"
  );
}

fn assert_window_pipeline_reopens(
  strategy: &SupervisorStrategy,
  boundary: Duration,
  past_boundary: Duration,
  label: &str,
) {
  let (limit, window) = strategy.restart_permission().expect("a finite window is checked against the history");
  assert!(window.is_some(), "{label}: finite window must stay Some");
  let mut history = RestartHistory::new();
  assert!(history.request_permission(limit, window, Duration::ZERO), "{label}: first restart at t=0 is permitted");
  assert!(
    !history.request_permission(limit, window, boundary),
    "{label}: second restart on inclusive boundary {boundary:?} is denied"
  );
  assert!(
    history.request_permission(limit, window, past_boundary),
    "{label}: restart at {past_boundary:?} past normalized window reopens and is permitted"
  );
}

#[test]
fn submillisecond_window_defers_one_for_one_decisions_to_history() {
  let child = child_ref("child");
  let plain =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(2), RestartWindow::Within(Duration::from_nanos(999)));
  let with_decider = plain.clone().with_decider(|_, _| Directive::Restart);

  // Even when a submillisecond window truncates to 0ms, it remains `Some` and
  // delegates restart permission to `RestartHistory` instead of pre-empting on
  // cumulative count.
  assert_eq!(plain.decide(FailureKind::MessageHandling), Directive::Restart);
  assert_eq!(with_decider.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
  let (_, window) = plain.restart_permission().expect("a finite submillisecond window uses the history");
  assert!(window.is_some(), "a finite submillisecond window stays Some");
}

#[test]
fn window_pipeline_denies_at_truncated_and_capped_inclusive_boundaries() {
  for (label, strategy) in windowed_strategies(RestartWindow::Within(Duration::from_micros(1_500))) {
    assert_window_pipeline_denies_at_boundary(&strategy, Duration::from_micros(1_000), label);
  }
  for (label, strategy) in windowed_strategies(RestartWindow::Within(Duration::from_nanos(999))) {
    assert_window_pipeline_denies_at_boundary(&strategy, Duration::ZERO, label);
  }
  for (label, strategy) in windowed_strategies(RestartWindow::Within(THIRTY_DAYS)) {
    assert_window_pipeline_denies_at_boundary(&strategy, Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS), label);
  }
}

#[test]
fn one_for_one_limited_1500us_window_reopens_at_1ms_plus_1ns() {
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::new(1),
    RestartWindow::Within(Duration::from_micros(1_500)),
  );
  assert_window_pipeline_reopens(
    &strategy,
    Duration::from_micros(1_000),
    Duration::from_micros(1_000) + Duration::from_nanos(1),
    "one_for_one(1) 1500us",
  );
}

#[test]
fn one_for_one_unlimited_1500us_window_reopens_at_1ms_plus_1ns() {
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::unlimited(),
    RestartWindow::Within(Duration::from_micros(1_500)),
  );
  assert_window_pipeline_reopens(
    &strategy,
    Duration::from_micros(1_000),
    Duration::from_micros(1_000) + Duration::from_nanos(1),
    "one_for_one(unlimited) 1500us",
  );
}

#[test]
fn all_for_one_1500us_window_reopens_at_1ms_plus_1ns() {
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_micros(1_500)));
  assert_window_pipeline_reopens(
    &strategy,
    Duration::from_micros(1_000),
    Duration::from_micros(1_000) + Duration::from_nanos(1),
    "all_for_one(1) 1500us",
  );
}

#[test]
fn one_for_one_limited_999ns_window_reopens_at_1ns() {
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_nanos(999)));
  assert_window_pipeline_reopens(&strategy, Duration::ZERO, Duration::from_nanos(1), "one_for_one(1) 999ns");
}

#[test]
fn one_for_one_unlimited_999ns_window_reopens_at_1ns() {
  let strategy = SupervisorStrategy::one_for_one_with_window(
    RestartLimit::unlimited(),
    RestartWindow::Within(Duration::from_nanos(999)),
  );
  assert_window_pipeline_reopens(&strategy, Duration::ZERO, Duration::from_nanos(1), "one_for_one(unlimited) 999ns");
}

#[test]
fn all_for_one_999ns_window_reopens_at_1ns() {
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(Duration::from_nanos(999)));
  assert_window_pipeline_reopens(&strategy, Duration::ZERO, Duration::from_nanos(1), "all_for_one(1) 999ns");
}

#[test]
fn one_for_one_limited_30_day_window_reopens_at_int_max_millis_plus_1ns() {
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(THIRTY_DAYS));
  let cap = Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS);
  assert_window_pipeline_reopens(&strategy, cap, cap + Duration::from_nanos(1), "one_for_one(1) 30d");
}

#[test]
fn one_for_one_unlimited_30_day_window_reopens_at_int_max_millis_plus_1ns() {
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Within(THIRTY_DAYS));
  let cap = Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS);
  assert_window_pipeline_reopens(&strategy, cap, cap + Duration::from_nanos(1), "one_for_one(unlimited) 30d");
}

#[test]
fn all_for_one_30_day_window_reopens_at_int_max_millis_plus_1ns() {
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Within(THIRTY_DAYS));
  let cap = Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS);
  assert_window_pipeline_reopens(&strategy, cap, cap + Duration::from_nanos(1), "all_for_one(1) 30d");
}

#[test]
fn decide_for_child_preserves_resume_across_retry_limits_and_strategies() {
  let child = child_ref("worker");

  let one_for_one_zero = SupervisorStrategy::one_for_one(0).with_decider(|_, _| Directive::Resume);
  assert_eq!(one_for_one_zero.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Resume);

  let one_for_one_window =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(0), RestartWindow::Within(Duration::from_secs(1)))
      .with_decider(|_, _| Directive::Resume);
  assert_eq!(one_for_one_window.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Resume);

  let all_for_one_zero =
    SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded).with_decider(|_, _| Directive::Resume);
  assert_eq!(all_for_one_zero.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Resume);
}

#[test]
fn unwindowed_finite_one_for_one_delegates_permission_to_history_and_counts_refusal() {
  for strategy in
    [SupervisorStrategy::one_for_one(1), SupervisorStrategy::one_for_one_restarting_initialization_failures(1)]
  {
    let (limit, window) = strategy
      .restart_permission()
      .expect("unwindowed finite one-for-one delegates restart permission to RestartHistory");
    assert!(window.is_none());
    let mut history = RestartHistory::new();
    assert!(history.request_permission(limit, window, Duration::ZERO));
    assert_eq!(history.count(), 1);
    assert!(!history.request_permission(limit, window, Duration::ZERO));
    assert_eq!(history.count(), 2);
  }
}

#[test]
fn all_constructors_enable_logging_by_default() {
  let constructors = [
    ("default_strategy", SupervisorStrategy::default_strategy()),
    ("stopping_strategy", SupervisorStrategy::stopping_strategy()),
    ("one_for_one", SupervisorStrategy::one_for_one(3)),
    (
      "one_for_one_restarting_initialization_failures",
      SupervisorStrategy::one_for_one_restarting_initialization_failures(3),
    ),
    (
      "one_for_one_with_window",
      SupervisorStrategy::one_for_one_with_window(RestartLimit::new(2), RestartWindow::Within(Duration::from_secs(1))),
    ),
    ("all_for_one", SupervisorStrategy::all_for_one(2, RestartWindow::Unbounded)),
    (
      "all_for_one_with_window",
      SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded),
    ),
  ];
  for (name, strategy) in constructors {
    assert!(strategy.is_logging_enabled(), "{name} must enable logging by default");
  }
}

#[test]
fn any_change_to_the_default_strategy_makes_it_another_one() {
  let default = SupervisorStrategy::default_strategy;
  assert!(default().is_default());
  assert!(default().with_logging_enabled(false).with_logging_enabled(true).is_default());

  let changed = [
    ("a decider", default().with_decider(SupervisorStrategy::default_decider)),
    ("a retry limit", default().with_max_nr_of_retries(RestartLimit::unlimited())),
    ("a hook for the end of a child", default().with_child_terminated(|_, _, _| {})),
    ("no log", default().with_logging_enabled(false)),
    ("a log filter", default().with_log_filter(|_| true)),
    ("stopping", SupervisorStrategy::stopping_strategy()),
    ("one-for-one", SupervisorStrategy::one_for_one(3)),
    ("all-for-one", SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded)),
  ];
  for (change, strategy) in changed {
    assert!(!strategy.is_default(), "{change} passes for the default strategy");
  }
}

#[test]
fn with_logging_enabled_toggles_and_survives_clone_and_chaining() {
  let disabled = SupervisorStrategy::one_for_one(3)
    .with_logging_enabled(false)
    .with_decider(|_, _| Directive::Restart)
    .with_child_terminated(|_, _, _| {});
  let cloned_disabled = disabled.clone();
  assert!(!disabled.is_logging_enabled());
  assert!(!cloned_disabled.is_logging_enabled());

  let reenabled = disabled.with_logging_enabled(true);
  let cloned_reenabled = reenabled.clone();
  assert!(cloned_reenabled.is_logging_enabled());
  assert!(reenabled.is_logging_enabled());
}

#[test]
fn with_log_filter_suppresses_matching_causes_and_respects_logging_enabled() {
  #[derive(Debug)]
  struct Suppressed;

  impl fmt::Display for Suppressed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("suppressed")
    }
  }

  impl Error for Suppressed {}

  let suppressed_cause = FailureCause::from_actor_error(ActorError::from(Suppressed));
  let other_cause = FailureCause::thrown(FailureKind::MessageHandling, Some("other".into()), None);

  let filtered = SupervisorStrategy::stopping_strategy().with_log_filter(|cause| !cause.is::<Suppressed>());
  let cloned_filtered = filtered.clone();
  assert!(!filtered.should_log_failure(&suppressed_cause));
  assert!(filtered.should_log_failure(&other_cause));
  assert!(!cloned_filtered.should_log_failure(&suppressed_cause));

  let disabled = filtered.with_logging_enabled(false);
  assert!(!disabled.should_log_failure(&other_cause));
}

#[test]
fn a_retry_limit_on_the_default_strategy_keeps_the_default_decider() {
  let strategy = SupervisorStrategy::default_strategy().with_max_nr_of_retries(RestartLimit::new(1));
  let child = child_ref("retry-limited-default");

  assert_eq!(strategy.max_nr_of_retries(), Some(1));
  assert!(strategy.has_custom_decider(), "the governing path must consult the kept decider");
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Restart);
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::Killed)), Directive::Stop);
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::DeathPact)), Directive::Stop);
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::Initialization)), Directive::Stop);
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::NonException)), Directive::Escalate);
}

#[test]
fn a_retry_limit_keeps_a_callers_decider() {
  let strategy = SupervisorStrategy::default_strategy()
    .with_decider(|_child, _cause| Directive::Resume)
    .with_max_nr_of_retries(RestartLimit::new(1));
  let child = child_ref("retry-limited-custom");

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::Killed)), Directive::Resume);
}

#[test]
fn a_retry_limit_on_the_stopping_strategy_keeps_stopping() {
  let strategy = SupervisorStrategy::stopping_strategy().with_max_nr_of_retries(RestartLimit::new(1));
  let child = child_ref("retry-limited-stopping");

  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::MessageHandling)), Directive::Stop);
  assert_eq!(strategy.decide_for_child(&child, &cause_of(FailureKind::NonException)), Directive::Escalate);
}
