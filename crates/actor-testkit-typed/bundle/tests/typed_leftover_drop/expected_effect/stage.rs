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

//! A `BehaviorTestKit` whose recorded effects hold values that panic when they are dropped (#3993).

use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_testkit_typed::behavior_test_kit::effect::{Effect, ReceiveTimeoutSet};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use serde::Deserialize;

/// The receive timeout that the behavior sets. No test waits for it.
pub(super) const TIMEOUT: Duration = Duration::from_secs(3600);
/// The number of a value that no recorded effect holds.
const UNKNOWN: usize = usize::MAX;
const DROP_PANICS: &str = "the drop of a value panics (expected)";
const COMPARISON_PANICS: &str = "the comparison of a value panics (expected)";

/// The call that checks the oldest effect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Method {
  ExpectEffect,
  ExpectEffectMatching,
}

impl Method {
  pub(super) const ALL: [Self; 2] = [Self::ExpectEffect, Self::ExpectEffectMatching];
}

/// How the expectation of the test compares with the oldest effect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Answer {
  Fits,
  Differs,
  /// The comparison itself panics: the `PartialEq` of the message, or the matcher.
  Breaks,
}

/// How a call ended for the test.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(super) enum Verdict {
  NoCall,
  Passed,
  AssertionFailed,
  ComparisonFailed,
  /// The panic of a drop reached the test in place of the result.
  DropFailed,
}

/// The drops of the values that the behavior was given. They panic until the test ends.
#[derive(Default)]
struct Drops {
  count: AtomicUsize,
  disarmed: AtomicBool,
}

/// A value of the user. The original notes its drop, and then panics. A copy does neither.
pub(super) struct Frail {
  number: usize,
  breaks: bool,
  drops: Option<Arc<Drops>>,
}

impl Frail {
  /// A value that the test compares with, whose drop does nothing.
  const fn quiet(number: usize, breaks: bool) -> Self {
    Self { number, breaks, drops: None }
  }
}

impl Clone for Frail {
  fn clone(&self) -> Self {
    Self::quiet(self.number, self.breaks)
  }
}

impl PartialEq for Frail {
  fn eq(&self, other: &Self) -> bool {
    assert!(!self.breaks && !other.breaks, "{COMPARISON_PANICS}");
    self.number == other.number
  }
}

impl fmt::Debug for Frail {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Frail({})", self.number)
  }
}

impl Drop for Frail {
  fn drop(&mut self) {
    if let Some(drops) = &self.drops {
      drops.count.fetch_add(1, Ordering::SeqCst);
      assert!(drops.disarmed.load(Ordering::SeqCst), "{DROP_PANICS}");
    }
  }
}

/// A kit whose behavior sets a receive timeout with each message that it gets, so the message moves
/// into the recorded effect and the kit keeps no other copy.
fn kit() -> BehaviorTestKit<Frail> {
  BehaviorTestKit::new(Behaviors::receive(|ctx: &mut dyn ActorContext<Frail>, message| {
    ctx.set_receive_timeout(TIMEOUT, message);
    Behaviors::same()
  }))
}

fn effect_with(number: usize, breaks: bool) -> Effect<Frail> {
  Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(TIMEOUT, Frail::quiet(number, breaks)))
}

/// Runs `body`, and returns the message of its panic. It is empty when `body` comes to its end.
fn failure_of(body: impl FnOnce()) -> String {
  match catch_unwind(AssertUnwindSafe(body)) {
    | Ok(()) => String::new(),
    | Err(panic) => panic.downcast_ref::<String>().cloned().expect("every panic here is formatted"),
  }
}

/// How a test fails that owns its kit, so that the kit goes while the assertion unwinds.
pub(super) fn failure_of_a_test(method: Method) -> String {
  failure_of(|| {
    let mut kit = kit();
    kit.run(Frail { number: 0, breaks: false, drops: Some(Arc::default()) });
    match method {
      | Method::ExpectEffect => kit.expect_effect(&Effect::NoEffects),
      | Method::ExpectEffectMatching => kit.expect_effect_matching(|_| None),
    }
  })
}

/// One kit, and what the test has seen of it.
pub(super) struct Stage {
  kit: BehaviorTestKit<Frail>,
  drops: Arc<Drops>,
  recorded: usize,
  taken: usize,
  verdict: Verdict,
  message: String,
}

impl Stage {
  pub(super) fn new() -> Self {
    let (kit, drops) = (kit(), Arc::default());
    Self { kit, drops, recorded: 0, taken: 0, verdict: Verdict::NoCall, message: String::new() }
  }

  /// Lets the behavior record one more effect.
  pub(super) fn record(&mut self) {
    self.kit.run(Frail { number: self.recorded, breaks: false, drops: Some(Arc::clone(&self.drops)) });
    self.recorded += 1;
  }

  /// Lets the test check the oldest effect. `Fits` expects no effect once all were taken.
  pub(super) fn expect(&mut self, method: Method, answer: Answer) {
    let none_left = self.taken == self.recorded;
    let expected = match answer {
      | Answer::Fits if none_left => Effect::NoEffects,
      | Answer::Fits => effect_with(self.taken, false),
      | Answer::Differs => effect_with(UNKNOWN, false),
      | Answer::Breaks => effect_with(self.taken, true),
    };
    self.taken += usize::from(!none_left);
    let kit = &mut self.kit;
    self.message = failure_of(|| match method {
      | Method::ExpectEffect => kit.expect_effect(&expected),
      | Method::ExpectEffectMatching => kit.expect_effect_matching(|effect| (expected == *effect).then_some(())),
    });
    self.verdict = match self.message.as_str() {
      | "" => Verdict::Passed,
      | DROP_PANICS => Verdict::DropFailed,
      | COMPARISON_PANICS => Verdict::ComparisonFailed,
      | _ => Verdict::AssertionFailed,
    };
  }

  pub(super) fn dropped(&self) -> usize {
    self.drops.count.load(Ordering::SeqCst)
  }

  pub(super) fn has_more(&self) -> bool {
    self.kit.has_effects()
  }

  pub(super) fn verdict(&self) -> Verdict {
    self.verdict
  }

  /// The message of the panic that ended the last call.
  pub(super) fn message(&self) -> &str {
    &self.message
  }
}

/// What the kit still keeps at its end is the matter of #3948, so those drops are quiet.
impl Drop for Stage {
  fn drop(&mut self) {
    self.drops.disarmed.store(true, Ordering::SeqCst);
  }
}
