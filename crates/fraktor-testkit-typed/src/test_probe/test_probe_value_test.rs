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

//! Unit tests for the `within`, `remaining` and `await_assert` bookkeeping of
//! [`TestProbe`](super::TestProbe), which the ported specs do not observe.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::{Duration, Instant},
};

use fraktor_actor_typed::behavior::Behaviors;

use super::TestProbe;
use crate::{actor_test_kit::ActorTestKit, test_kit_settings::TestKitSettings, FishingOutcome};

use std::any::Any;
use std::thread;
fn probe(kit: &ActorTestKit) -> TestProbe<u32> {
  TestProbe::with_settings(kit.system(), "probe", kit.test_kit_settings())
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned()))
    .unwrap_or_default()
}

#[test]
fn a_wait_without_a_limit_waits_for_what_is_left_of_the_enclosing_within() {
  let kit = ActorTestKit::new("TestProbeValueWithinBoundsDefault");
  let probe = probe(&kit);
  let started = Instant::now();

  let failure =
    catch_unwind(AssertUnwindSafe(|| probe.within_max(Duration::from_millis(200), || probe.receive_message())))
      .expect_err("receive_message found a message although none was sent");

  assert!(panic_text(failure.as_ref()).contains("during receiveMessage"), "{}", panic_text(failure.as_ref()));
  assert!(
    started.elapsed() < TestKitSettings::new().dilated(Duration::from_secs(2)),
    "the wait took the 3s default instead of the within block's 200ms"
  );
}

#[test]
fn remaining_or_default_returns_the_default_outside_and_the_rest_inside_a_within() {
  let kit = ActorTestKit::new("TestProbeValueRemainingOrDefault");
  let probe = probe(&kit);
  let settings = kit.test_kit_settings();

  assert_eq!(probe.remaining_or_default(), settings.single_expect_default_timeout());
  let inside = probe.within_max(Duration::from_millis(500), || probe.remaining_or_default());
  assert!(inside <= settings.dilated(Duration::from_millis(500)), "{inside:?}");
  assert_eq!(probe.remaining_or(Duration::from_millis(7)), Duration::from_millis(7));
}

#[test]
#[should_panic(expected = "`remaining` may not be called outside of `within`")]
fn remaining_panics_outside_of_a_within() {
  let kit = ActorTestKit::new("TestProbeValueRemainingOutside");
  probe(&kit).remaining();
}

#[test]
fn a_nested_within_is_bounded_by_the_enclosing_one() {
  let kit = ActorTestKit::new("TestProbeValueNestedWithin");
  let probe = probe(&kit);

  let inner =
    probe.within_max(Duration::from_millis(300), || probe.within_max(Duration::from_secs(5), || probe.remaining()));

  assert!(inner <= kit.test_kit_settings().dilated(Duration::from_millis(300)), "{inner:?}");
}

#[test]
#[should_panic(expected = "required min time")]
fn a_nested_within_panics_when_the_enclosing_one_has_less_than_its_min_left() {
  let kit = ActorTestKit::new("TestProbeValueNestedMin");
  let probe = probe(&kit);

  probe.within_max(Duration::from_millis(100), || {
    probe.within(TestKitSettings::new().dilated(Duration::from_millis(500)), Duration::from_secs(1), || ())
  });
}

#[test]
#[should_panic(expected = "should at least have been")]
fn within_panics_when_the_block_is_quicker_than_min() {
  let kit = ActorTestKit::new("TestProbeValueWithinMin");
  probe(&kit).within(TestKitSettings::new().dilated(Duration::from_millis(200)), Duration::from_secs(1), || ());
}

#[test]
#[should_panic(expected = "exceeding")]
fn within_panics_when_the_block_takes_longer_than_max() {
  let kit = ActorTestKit::new("TestProbeValueWithinMax");
  probe(&kit).within_max(Duration::from_millis(50), || {
    thread::sleep(TestKitSettings::new().dilated(Duration::from_millis(150)))
  });
}

#[test]
fn within_tolerates_an_overrun_when_the_last_check_saw_no_message() {
  let kit = ActorTestKit::new("TestProbeValueWithinNoMessage");
  let probe = probe(&kit);

  probe.within_max(Duration::from_millis(50), || {
    probe.expect_no_message_within(TestKitSettings::new().dilated(Duration::from_millis(150)))
  });
}

#[test]
fn within_restores_the_enclosing_deadline_when_its_block_panics() {
  let kit = ActorTestKit::new("TestProbeValueWithinRestore");
  let probe = probe(&kit);

  let outcome =
    catch_unwind(AssertUnwindSafe(|| probe.within_max(Duration::from_millis(100), || panic!("block failed"))));

  assert!(outcome.is_err());
  assert_eq!(probe.remaining_or_default(), kit.test_kit_settings().single_expect_default_timeout());
}

#[test]
fn await_assert_retries_until_the_assertion_holds() {
  let kit = ActorTestKit::new("TestProbeValueAwaitAssertRetry");
  let probe = probe(&kit);
  let mut attempts = 0;

  let result =
    probe.await_assert(Duration::from_secs(3), TestKitSettings::new().dilated(Duration::from_millis(10)), || {
      attempts += 1;
      assert!(attempts >= 3, "attempt {attempts}");
      attempts
    });

  assert_eq!(result, 3);
}

#[test]
fn fishing_collects_only_what_the_fisher_keeps() {
  let kit = ActorTestKit::new("TestProbeValueFishIgnore");
  let probe = probe(&kit);
  for message in [1, 2, 3, 4] {
    probe.actor_ref().tell(message);
  }

  let result = probe.fish_for_message(Duration::from_secs(1), "", |message| match *message {
    | 2 => FishingOutcome::ContinueAndIgnore,
    | 4 => FishingOutcome::Complete,
    | _ => FishingOutcome::Continue,
  });

  assert_eq!(result, vec![1, 3, 4]);
}

#[test]
#[should_panic(expected = "required min time")]
fn a_within_panics_when_the_enclosing_one_has_already_run_out() {
  let kit = ActorTestKit::new("TestProbeValueWithinExpired");
  let probe = probe(&kit);

  probe.within_max(Duration::from_millis(10), || {
    probe.expect_no_message_within(TestKitSettings::new().dilated(Duration::from_millis(30)));
    probe.within_max(Duration::from_secs(1), || {
      probe.expect_no_message_within(TestKitSettings::new().dilated(Duration::from_millis(1)))
    });
  });
}

#[test]
fn fishing_times_out_while_an_actor_keeps_sending() {
  let kit = ActorTestKit::new("TestProbeValueFishEndless");
  let probe = probe(&kit);
  let target = probe.actor_ref().clone();
  let sender = kit.spawn(Behaviors::receive(move |context, n: u32| {
    target.tell(n);
    context.self_ref().tell(n.wrapping_add(1));
    Behaviors::same()
  }));
  sender.tell(0);
  let started = Instant::now();

  let failure = catch_unwind(AssertUnwindSafe(|| {
    probe.fish_for_message(Duration::from_millis(100), "", |_| FishingOutcome::Continue)
  }))
  .expect_err("fishing completed although the fisher never completes");

  assert!(panic_text(failure.as_ref()).contains("during fishForMessage"));
  assert!(
    started.elapsed() < TestKitSettings::new().dilated(Duration::from_secs(3)),
    "fishing ran {:?} past its timeout",
    started.elapsed()
  );
}

#[test]
fn a_short_await_assert_delivers_the_messages_of_the_system() {
  let kit = ActorTestKit::new("TestProbeValueAwaitAssertShort");
  let probe = probe(&kit);
  let received = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&received);
  let actor = kit.spawn(Behaviors::receive_message(move |_: u32| {
    flag.store(true, Ordering::SeqCst);
    Behaviors::same()
  }));
  actor.tell(1);

  probe.await_assert(Duration::from_millis(50), TestKitSettings::new().dilated(Duration::from_millis(100)), || {
    assert!(received.load(Ordering::SeqCst), "the actor has not run yet");
  });
}

#[test]
fn await_assert_waits_only_for_what_is_left_after_a_slow_attempt() {
  let kit = ActorTestKit::new("TestProbeValueAwaitAssertSlow");
  let probe = probe(&kit);
  let started = Instant::now();

  // At factor 1.0, each attempt takes 150ms of the 200ms. The wait after the first one must
  // be the 50ms left, not the 200ms computed before the attempt: two attempts
  // and the wait take about 350ms, against 500ms when the wait overruns.
  let outcome = catch_unwind(AssertUnwindSafe(|| {
    probe.await_assert(Duration::from_millis(200), TestKitSettings::new().dilated(Duration::from_millis(400)), || {
      thread::sleep(TestKitSettings::new().dilated(Duration::from_millis(150)));
      panic!("the assertion never holds");
    })
  }));

  assert!(outcome.is_err());
  assert!(
    started.elapsed() < TestKitSettings::new().dilated(Duration::from_millis(450)),
    "await_assert took {:?}",
    started.elapsed()
  );
}
