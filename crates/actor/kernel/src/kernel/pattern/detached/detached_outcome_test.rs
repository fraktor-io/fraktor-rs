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

//! The waker of the one that waits is cloned, dropped and woken only while the lock
//! of the outcome is free, because that is code of the caller. So is the drop of a
//! result that nobody takes.

use std::sync::Arc as StdArc;

use portable_atomic::{AtomicUsize, Ordering};

use super::DetachedOutcome;
use crate::kernel::sync::Arc;
use crate::kernel::tests::LockProbe;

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
