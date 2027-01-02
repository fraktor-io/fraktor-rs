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

//! A function that the test gives to `within` or `await_assert`, and whose own values panic as they are
//! dropped (#4178).
//!
//! Pekko throws the `AssertionError` of `within` before it runs the block, and the last failure of
//! `awaitAssert` at the deadline. It leaves the function to the garbage collector
//! (`TestProbeImpl.scala:135-157,375-402`).

use std::{
  cell::Cell,
  panic::panic_any,
  sync::atomic::{AtomicBool, Ordering},
  thread,
  time::{Duration, Instant},
};

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

use super::{
  support::failure_of,
  value::{Notes, Value},
};
use crate::frail::in_child_process;

/// No case takes so long.
const AMPLE: Duration = Duration::from_secs(9);
const MODULE: &str = "test_kit_queue_drop::given_function_test";

/// Runs `case` in a child process, as the panic of a drop aborts a process that unwinds already.
fn with_a_probe(name: &str, case: impl FnOnce(&Notes, &TestProbe<u32>)) {
  in_child_process(&format!("{MODULE}::{name}"), || {
    let kit = ActorTestKit::new("GivenFunctionDrop");
    case(&Notes::default(), &kit.create_test_probe());
  });
}

/// Waits until the block that runs has no time left, and the clock has gone on since.
fn run_out_of_time(probe: &TestProbe<u32>) {
  while !probe.remaining().is_zero() {
    thread::yield_now();
  }
  let end = Instant::now();
  while Instant::now() <= end {
    thread::yield_now();
  }
}

#[test]
fn a_block_starts_after_the_end_of_the_outer_one() {
  with_a_probe("a_block_starts_after_the_end_of_the_outer_one", |notes, probe| {
    let (value, has_run) = (notes.value(1), AtomicBool::new(false));
    let failure = failure_of(|| {
      probe.within_max(Duration::from_millis(1), || {
        run_out_of_time(probe);
        probe.within_max(AMPLE, || {
          has_run.store(true, Ordering::Relaxed);
          // The block owns the value.
          drop(value);
        });
      });
    });
    assert!(failure.starts_with("required min time 0ns not possible, only -"), "{failure}");
    assert!(!has_run.into_inner());
    assert_eq!(notes.dropped(), [1]);
  });
}

#[test]
fn a_block_needs_more_time_than_the_outer_one_has() {
  with_a_probe("a_block_needs_more_time_than_the_outer_one_has", |notes, probe| {
    let value = notes.value(1);
    let min = TestTimeFactor::from_env().dilated(AMPLE * 2);
    let failure = failure_of(|| {
      probe.within_max(AMPLE, || {
        probe.within(min, min, || drop(value));
      });
    });
    assert!(failure.starts_with(&format!("required min time {min:?} not possible, only ")), "{failure}");
    assert_eq!(notes.dropped(), [1]);
  });
}

#[test]
fn an_assertion_still_fails_at_the_deadline() {
  with_a_probe("an_assertion_still_fails_at_the_deadline", |notes, probe| {
    let failing = |value: Value| {
      move || {
        value.look();
        panic!("no {} yet", value.name())
      }
    };
    let (first, second, third) = (notes.value(1), notes.value(2), notes.value(3));
    let interval = Duration::from_millis(1);
    let failures = [
      failure_of(|| probe.await_assert(Duration::ZERO, interval, failing(first))),
      failure_of(|| probe.await_assert_within(Duration::from_millis(1), failing(second))),
      failure_of(|| {
        probe.within_max(Duration::from_millis(1), || {
          run_out_of_time(probe);
          probe.await_assert_default(failing(third));
        });
      }),
    ];
    assert_eq!(failures, ["no value 1 yet", "no value 2 yet", "no value 3 yet"]);
    assert_eq!(notes.dropped(), [1, 2, 3]);
  });
}

/// The payload of a failed attempt is a value of the test, too, and nobody hears of it.
#[test]
fn an_assertion_holds_after_a_failure_whose_drop_panics() {
  with_a_probe("an_assertion_holds_after_a_failure_whose_drop_panics", |notes, probe| {
    let (owned, attempts) = (notes.value(1), Cell::new(0));
    let seen = probe.await_assert(AMPLE, Duration::ZERO, || {
      attempts.set(attempts.get() + 1);
      if attempts.get() == 1 {
        panic_any(notes.value(2));
      }
      owned.id() + 40
    });
    assert_eq!((seen, attempts.get()), (41, 2));
    assert_eq!(notes.dropped(), [2]);
    owned.disarm();
  });
}

/// The function goes before the caller gets the result, which is a value of the test as well.
#[test]
fn an_assertion_returns_a_value_when_its_own_drop_panics() {
  with_a_probe("an_assertion_returns_a_value_when_its_own_drop_panics", |notes, probe| {
    let owned = notes.value(1);
    let made = notes.clone();
    let result = probe.await_assert(AMPLE, Duration::ZERO, move || made.value(owned.id() + 1));
    assert_eq!((result.id(), notes.dropped()), (2, vec![1]));
    result.disarm();
  });
}

/// The end of the wait is behind the last instant that the clock can tell, which fails before the
/// function runs.
#[test]
fn a_limit_is_too_far_away() {
  with_a_probe("a_limit_is_too_far_away", |notes, probe| {
    let (block, assertion) = (notes.value(1), notes.value(2));
    let failures = [
      failure_of(|| probe.within_max(Duration::MAX, || drop(block))),
      failure_of(|| probe.await_assert(Duration::MAX, Duration::ZERO, move || assertion.look())),
    ];
    assert!(failures.iter().all(|failure| failure.contains("overflow")), "{failures:?}");
    assert_eq!(notes.dropped(), [1, 2]);
  });
}
