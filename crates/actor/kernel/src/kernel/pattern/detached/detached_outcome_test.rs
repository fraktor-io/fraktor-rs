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

//! The waker or the callback of the one that waits is cloned, dropped and called only
//! while the lock of the outcome is free, because that is code of the caller. So is the
//! drop of a result that nobody takes.

use alloc::boxed::Box;
use std::sync::Arc as StdArc;

use portable_atomic::{AtomicUsize, Ordering};

use super::DetachedOutcome;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::pattern::detached::outcome_callback::OutcomeCallback;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{report_that_leaves, FailingReports, LockProbe, REPORT_OF_REFUSAL};

fn probed() -> (Arc<DetachedOutcome<u32>>, StdArc<LockProbe>) {
  let outcome = Arc::new(DetachedOutcome::new());
  let looked_at = Arc::clone(&outcome);
  (outcome, LockProbe::new(move || looked_at.state.try_with(|_| ()).is_none()))
}

#[test]
fn the_waker_of_a_waiter_is_cloned_dropped_and_woken_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending(), "the first poll keeps its waker");
  assert!(outcome.poll(&probe.waker()).is_pending(), "a second poll replaces the first waker");
  outcome.complete(Ok(7));
  assert!(outcome.poll(&probe.waker()).is_ready(), "a poll after the end keeps no waker");
  assert!(probe.calls() >= 9, "every path ran: {}", probe.calls());
  assert_eq!(probe.under_lock(), 0, "a waker was cloned, dropped or woken under the lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no waker");
}

#[test]
fn an_abandoned_outcome_lets_go_of_the_waker_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending());
  outcome.abandon();
  assert!(outcome.poll(&probe.waker()).is_pending(), "nobody ends abandoned work");
  assert_eq!(probe.under_lock(), 0, "a waker was dropped under the lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no waker");
}

#[test]
fn a_waiter_that_goes_lets_go_of_its_waker_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending());
  outcome.waiter_goes();
  assert_eq!(probe.under_lock(), 0, "a waker was dropped under the lock");
  assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no waker");
}

/// A result that notes whether the lock of its outcome is taken when it is dropped.
struct ProbedResult {
  outcome: Arc<DetachedOutcome<Self>>,
  drops_outside: StdArc<AtomicUsize>,
}

impl Drop for ProbedResult {
  fn drop(&mut self) {
    if self.outcome.state.try_with(|_| ()).is_some() {
      self.drops_outside.fetch_add(1, Ordering::AcqRel);
    }
  }
}

/// The result holds its outcome, so an outcome that kept it would never go.
#[test]
fn a_result_that_nobody_takes_is_dropped_outside_the_lock() {
  type Side = fn(&DetachedOutcome<ProbedResult>, ProbedResult);
  let sides: [(&str, Side); 2] = [
    ("the waiter goes first", |outcome, result| {
      outcome.waiter_goes();
      outcome.complete(Ok(result));
    }),
    ("the work ends first", |outcome, result| {
      outcome.complete(Ok(result));
      outcome.waiter_goes();
    }),
  ];
  for (order, run) in sides {
    let outcome = Arc::new(DetachedOutcome::new());
    let drops_outside = StdArc::new(AtomicUsize::new(0));
    run(&outcome, ProbedResult { outcome: Arc::clone(&outcome), drops_outside: StdArc::clone(&drops_outside) });
    assert_eq!(drops_outside.load(Ordering::Acquire), 1, "{order}");
    assert_eq!(Arc::strong_count(&outcome), 1, "the outcome keeps no result: {order}");
  }
}

/// A callback whose call wakes a waker of `probe`, and which drops that waker.
fn probing(probe: &StdArc<LockProbe>) -> OutcomeCallback<u32> {
  let waker = probe.waker();
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  OutcomeCallback::new(move |_| waker.wake_by_ref(), executor)
}

#[test]
fn a_callback_is_called_and_dropped_outside_the_lock() {
  let (outcome, probe) = probed();
  assert!(outcome.poll(&probe.waker()).is_pending());
  outcome.call(probing(&probe));
  outcome.complete(Ok(7));

  let (ended, ended_probe) = probed();
  ended.complete(Ok(7));
  ended.call(probing(&ended_probe));

  let (abandoned, abandoned_probe) = probed();
  abandoned.call(probing(&abandoned_probe));
  abandoned.abandon();
  abandoned.call(probing(&abandoned_probe));

  // Each callback is dropped, and called where there is an outcome. The first one takes
  // the place of a waker, which was cloned and dropped twice.
  for (path, probe, calls) in [("later", probe, 5), ("at once", ended_probe, 2), ("never", abandoned_probe, 2)] {
    assert_eq!((probe.calls(), probe.under_lock()), (calls, 0), "{path}");
    assert_eq!(StdArc::strong_count(&probe), 1, "the outcome keeps no callback: {path}");
  }
}

/// `on_complete` consumes the future, whose drop says that the waiter goes.
#[test]
fn a_callback_stays_when_its_future_goes() {
  let (outcome, probe) = probed();
  outcome.call(probing(&probe));
  outcome.waiter_goes();
  assert_eq!(probe.calls(), 0);
  outcome.complete(Ok(7));
  assert_eq!(probe.calls(), 2, "the callback is called and dropped");
}

/// What `reportFailure` throws for a callback that the context refuses leaves the one that
/// completes the promise, and `onComplete` where the promise was completed before.
#[test]
fn a_report_that_panics_for_a_refused_callback_reaches_the_one_that_submits_it() {
  let executor = Arc::new(FailingReports::refusing());
  let callback = || OutcomeCallback::<u32>::new(|_| {}, Arc::clone(&executor) as Arc<dyn TaskExecutor>);
  let outcome = DetachedOutcome::new();
  outcome.call(callback());
  assert_eq!(report_that_leaves(|| outcome.complete(Ok(7))), REPORT_OF_REFUSAL);

  let ended = DetachedOutcome::new();
  ended.complete(Ok(7));
  assert_eq!(report_that_leaves(|| ended.call(callback())), REPORT_OF_REFUSAL);
}

/// What `reportFailure` throws for a callback that throws ends the task of the callback, whose
/// `TaskInvocation.run` reports it (`AbstractDispatcher.scala:58-64`).
#[test]
fn a_report_that_panics_for_a_callback_that_panics_leaves_its_task() {
  let executor = Arc::new(FailingReports::default());
  let outcome = DetachedOutcome::<u32>::new();
  outcome.call(OutcomeCallback::new(|_| panic!("the callback broke"), Arc::clone(&executor) as Arc<dyn TaskExecutor>));
  outcome.complete(Ok(7));
  let left = executor.run_next().expect_err("the panic of the report leaves the task");
  assert_eq!(left.downcast_ref::<alloc::string::String>().unwrap(), "report of the callback broke");
}
