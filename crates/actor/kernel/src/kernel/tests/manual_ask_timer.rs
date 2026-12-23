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

//! A clock and deadline timer for an ask that a test moves by hand, so that a
//! test of the ask's deadline does not depend on how long its own steps take.
//!
//! Both live on the test's thread: the clock reads what the test set, and the
//! timer keeps each decision until the test runs the ones that are due. A
//! cancel drops its decision at once, as the port's `DeadlineTimer` asks.

use core::cell::{Cell, RefCell};
use core::iter;
use core::time::Duration;
use std::boxed::Box;
use std::vec::Vec;

use fraktor_actor_port::{execution_host, DeadlineDecision, DeadlineJob};

use crate::kernel::pattern::{AskDeadline, AskTimer};
use crate::kernel::routing::AskTimeoutException;

use core::fmt;
use std::thread_local;

/// The time a decision is due at, and the decision until it runs or is
/// cancelled.
struct Held {
  due: Duration,
  decide: Option<DeadlineDecision>,
}

thread_local! {
  static NOW: Cell<Duration> = const { Cell::new(Duration::ZERO) };
  static HELD: RefCell<Vec<Held>> = const { RefCell::new(Vec::new()) };
}

/// The ask timer whose clock and decisions this thread's test moves.
pub(crate) const MANUAL_ASK_TIMER: AskTimer = AskTimer { schedule_after: hold, now: read };

fn read() -> Duration {
  NOW.with(Cell::get)
}

fn hold(delay: Duration, decide: DeadlineDecision) -> Box<dyn FnOnce() + Send> {
  let due = read().saturating_add(delay);
  let index = HELD.with(|held| {
    let mut held = held.borrow_mut();
    held.push(Held { due, decide: Some(decide) });
    held.len() - 1
  });
  Box::new(move || {
    // Dropped after the borrow ends: the drop releases the ask it keeps.
    let cancelled = HELD.with(|held| held.borrow_mut()[index].decide.take());
    drop(cancelled);
  })
}

/// The deadline `timeout` from now on the manual clock, failing with the
/// exception an ask to `target` of `message_type` expires with.
pub(crate) fn manual_deadline(timeout: Duration, target: &dyn fmt::Display, message_type: &str) -> AskDeadline {
  AskDeadline::on_clock(Some(read()), timeout, AskTimeoutException::timed_out(target, timeout, message_type, None))
}

/// Moves the manual clock forward by `by`, without running any decision.
pub(crate) fn advance_manual_clock(by: Duration) {
  NOW.with(|now| now.set(now.get().saturating_add(by)));
}

/// Takes the first decision that is due and not cancelled.
fn take_due() -> Option<DeadlineDecision> {
  let now = read();
  HELD.with(|held| {
    held
      .borrow_mut()
      .iter_mut()
      .find(|held| held.due <= now && held.decide.is_some())
      .and_then(|held| held.decide.take())
  })
}

/// Runs the decisions that are due and not cancelled, and the deliveries they
/// hand back, until none is left; a decision may schedule another.
pub(crate) fn run_due_decisions() {
  while let Some(decide) = take_due() {
    if let Some(delivery) = decide() {
      delivery();
    }
  }
}

/// Runs the decisions that are due, and returns the deliveries they hand back
/// without running them, as a timer whose delivery thread has not come yet.
pub(crate) fn decide_due_decisions() -> Vec<DeadlineJob> {
  iter::from_fn(take_due).filter_map(|decide| decide()).collect()
}

/// The decisions on this thread that are reserved: not cancelled and not run.
pub(crate) fn armed_decisions() -> usize {
  HELD.with(|held| held.borrow().iter().filter(|held| held.decide.is_some()).count())
}

/// Drops every decision this thread's timer holds, so that a test that
/// replays several runs on one thread starts each run with none armed.
pub(crate) fn retire_manual_decisions() {
  let retired: Vec<DeadlineDecision> =
    HELD.with(|held| held.borrow_mut().iter_mut().filter_map(|held| held.decide.take()).collect());
  drop(retired);
}

/// Sets the manual clock to the execution host's wait clock, for a test of
/// an ask whose deadline is taken on the host's clock, so that the manual
/// timer's due times and the deadline are on one clock.
pub(crate) fn sync_manual_clock_to_host() {
  let host = execution_host().wait_time().expect("the test host has a wait clock");
  NOW.with(|now| now.set(host));
}
