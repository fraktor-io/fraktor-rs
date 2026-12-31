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

//! A `BehaviorTestKit` that checks the oldest effect, if the drop of that effect panics (#3993).
//!
//! The call takes the effect out of the kit, so the effect goes before the call ends. When the check
//! fails, the panic of that drop would meet the unwind of the assertion and abort the test process.
//! So every case runs in a child process of this binary, whose end is part of the check. Pekko throws
//! an `AssertionError` and leaves the effect to the garbage collector
//! (`BehaviorTestKitImpl.scala:119-124,136-145`).
//!
//! `replay` compares the same calls with `behavior_test_kit_expect_effect_drop_boundary.qnt`.

mod replay;
mod stage;

use super::in_a_child_process;
use replay::another_kit_runs;
use stage::{Answer, Method, Stage, Verdict, TIMEOUT};

/// Checks one effect, which goes once whatever the outcome is. Returns the message of the failure.
fn check(method: Method, answer: Answer, verdict: Verdict) -> String {
  let mut stage = Stage::new();
  stage.record();
  assert_eq!(stage.dropped(), 0, "the kit keeps the only value");

  stage.expect(method, answer);

  assert_eq!(stage.verdict(), verdict, "the end of the call: {}", stage.message());
  assert_eq!(stage.dropped(), 1, "the effect goes once");
  assert!(!stage.has_more(), "the kit has given the effect out");
  assert!(another_kit_runs(), "the test goes on");
  stage.message().to_string()
}

fn recorded() -> String {
  format!("ReceiveTimeoutSet(ReceiveTimeoutSet {{ duration: {TIMEOUT:?}, message: Some(Frail(0)) }})")
}

#[test]
fn expect_effect_fails_with_its_assertion() {
  in_a_child_process("expected_effect::expect_effect_fails_with_its_assertion", || {
    let message = check(Method::ExpectEffect, Answer::Differs, Verdict::AssertionFailed);
    assert!(message.starts_with("expected: ReceiveTimeoutSet("), "{message}");
    assert!(message.ends_with(&format!("but found {}", recorded())), "{message}");
  });
}

#[test]
fn expect_effect_matching_fails_with_its_assertion() {
  in_a_child_process("expected_effect::expect_effect_matching_fails_with_its_assertion", || {
    let message = check(Method::ExpectEffectMatching, Answer::Differs, Verdict::AssertionFailed);
    assert_eq!(message, format!("expected matching effect but got: {}", recorded()));
  });
}

#[test]
fn a_comparison_that_panics_in_expect_effect_reaches_the_test() {
  in_a_child_process("expected_effect::a_comparison_that_panics_in_expect_effect_reaches_the_test", || {
    check(Method::ExpectEffect, Answer::Breaks, Verdict::ComparisonFailed);
  });
}

#[test]
fn a_matcher_that_panics_reaches_the_test() {
  in_a_child_process("expected_effect::a_matcher_that_panics_reaches_the_test", || {
    check(Method::ExpectEffectMatching, Answer::Breaks, Verdict::ComparisonFailed);
  });
}

/// The check holds, so the drop of the effect must not fail it either.
#[test]
fn an_expectation_that_holds_passes() {
  in_a_child_process("expected_effect::an_expectation_that_holds_passes", || {
    Method::ALL.into_iter().for_each(|method| {
      check(method, Answer::Fits, Verdict::Passed);
    });
  });
}

/// The kit of a real test goes while the failed assertion unwinds.
#[test]
fn a_test_that_owns_the_kit_fails_with_the_assertion() {
  in_a_child_process("expected_effect::a_test_that_owns_the_kit_fails_with_the_assertion", || {
    Method::ALL.into_iter().for_each(|method| {
      let message = stage::failure_of_a_test(method);
      assert!(message.starts_with("expected") && message.ends_with(&recorded()), "{message}");
    });
  });
}
