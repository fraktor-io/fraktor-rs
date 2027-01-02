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

//! Fishing of a typed probe that fails while it holds values whose drops panic (#4009).
//!
//! Pekko throws an `AssertionError` that names the messages seen so far, and leaves them to the garbage
//! collector (`TestProbeImpl.scala:300-332`).

use std::{
  env,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome};

const IN_CHILD: &str = "FRAKTOR_TEST_PROBE_FISHING_DROP_CHILD";

/// Whether the drops of the values panic. They do so only during the call under test.
static ARMED: AtomicBool = AtomicBool::new(false);

/// Runs `body` in a child process of this binary, as a second panic during an unwind aborts the process.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let module = module_path!().split_once("::").expect("a module of the test crate").1;
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Runs `call`, in which the drop of each value panics, and returns the message that it fails with.
fn failure_of(call: impl FnOnce()) -> String {
  ARMED.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(false, Ordering::SeqCst);
  *outcome.expect_err("the call fails").downcast::<String>().expect("the message of an assertion")
}

/// A value of the user.
#[derive(Clone, Debug)]
struct Held(u32);

impl Held {
  /// Borrows the whole value, so that a closure owns it and no copy of its number.
  const fn number(&self) -> u32 {
    self.0
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    assert!(!ARMED.load(Ordering::SeqCst), "the drop of a value panics (expected)");
  }
}

/// A probe whose queue holds the values 1 and 2.
fn probe_with_two_values() -> (ActorTestKit, TestProbe<Held>) {
  let kit = ActorTestKit::new("TestProbeFishingDrop");
  let probe = kit.create_test_probe::<Held>();
  probe.actor_ref().tell(Held(1));
  probe.actor_ref().tell(Held(2));
  kit.system().classic().downgrade().run_until_idle();
  (kit, probe)
}

#[test]
fn an_unmatched_message_is_named_when_the_drops_of_the_messages_panic() {
  in_a_child_process("an_unmatched_message_is_named_when_the_drops_of_the_messages_panic", || {
    let (_kit, probe) = probe_with_two_values();
    let failure = failure_of(|| {
      drop(
        probe.fish_for_message_pf(Duration::ZERO, "the hint", |held| (held.0 == 1).then_some(FishingOutcome::Continue)),
      );
    });
    assert_eq!(
      failure,
      "Unexpected message Held(2) while fishing for messages, seen messages [Held(1)], hint: the hint"
    );
  });
}

#[test]
fn a_refusal_keeps_its_message_when_the_drop_of_the_fisher_panics() {
  in_a_child_process("a_refusal_keeps_its_message_when_the_drop_of_the_fisher_panics", || {
    let (_kit, probe) = probe_with_two_values();
    let refused = Held(1);
    let failure = failure_of(|| {
      drop(probe.fish_for_message(Duration::ZERO, "the hint", move |_| {
        FishingOutcome::Fail(format!("no message after {}", refused.number()))
      }));
    });
    assert_eq!(failure, "no message after 1, hint: the hint");
  });
}

#[test]
fn an_unmatched_message_is_named_when_the_drop_of_the_fisher_panics() {
  in_a_child_process("an_unmatched_message_is_named_when_the_drop_of_the_fisher_panics", || {
    let (_kit, probe) = probe_with_two_values();
    let wanted = Held(3);
    let failure = failure_of(|| {
      drop(probe.fish_for_message_pf(Duration::ZERO, "the hint", move |held| {
        (held.0 == wanted.number()).then_some(FishingOutcome::Complete)
      }));
    });
    assert_eq!(failure, "Unexpected message Held(1) while fishing for messages, seen messages [], hint: the hint");
  });
}

/// The other ends of `fishForMessagePF`: no message is left, the fisher refuses one, or it panics itself
/// (`TestProbeImpl.scala:300-332`).
#[test]
fn a_partial_fisher_whose_drop_panics_hides_no_failure() {
  in_a_child_process("a_partial_fisher_whose_drop_panics_hides_no_failure", || {
    let fish = |answer: fn(&Held, &Held) -> Option<FishingOutcome>| {
      let (_kit, probe) = probe_with_two_values();
      let owned = Held(3);
      failure_of(|| drop(probe.fish_for_message_pf(Duration::ZERO, "the hint", move |held| answer(held, &owned))))
    };
    let failures = [
      fish(|_, _| Some(FishingOutcome::Continue)),
      fish(|held, owned| Some(FishingOutcome::Fail(format!("{held:?} before {owned:?}")))),
      fish(|held, owned| panic!("{held:?} breaks the fisher of {owned:?}")),
    ];
    let expected = [
      "timeout (0ns) during fishForMessage, seen messages [Held(1), Held(2)], hint: the hint",
      "Held(1) before Held(3), hint: the hint",
      "Held(1) breaks the fisher of Held(3)",
    ];
    assert_eq!(failures, expected);
  });
}
