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
  mem,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::behavior::Behaviors;

use super::TestProbe;
use crate::{actor_test_kit::ActorTestKit, test_kit_settings::TestKitSettings, FishingOutcome};

use std::any::Any;
use std::thread;
use std::thread::ThreadId;

/// The deliveries of an actor that always has one more message waiting.
///
/// The system delivers its messages on the thread that waits, so an actor that takes at least as
/// long for one message as a probe may wait uses up the wait with its first message. The probe
/// looks at the system once more before it gives up, so a wait of the right length sees at most
/// two deliveries. A pause of the machine only makes them fewer; a wait that is too long sees more.
struct BusyActor(Arc<Mutex<Vec<ThreadId>>>);

impl BusyActor {
  /// Spawns the actor, which takes `step` for each message and then calls `each` with its number.
  fn spawn(kit: &ActorTestKit, step: Duration, each: impl Fn(u32) + Send + Sync + 'static) -> Self {
    let deliveries = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&deliveries);
    let actor = kit.spawn(Behaviors::receive(move |context, n: u32| {
      log.lock().unwrap().push(thread::current().id());
      thread::sleep(step);
      each(n);
      context.self_ref().tell(n.wrapping_add(1));
      Behaviors::same()
    }));
    actor.tell(0);
    Self(deliveries)
  }

  fn assert_used_up_one_wait(&self) {
    let deliveries = self.0.lock().unwrap();
    let here = thread::current().id();
    assert!(deliveries.iter().all(|thread| *thread == here), "the actor did not run on the waiting thread");
    assert!(deliveries.len() <= 2, "the wait went on for {} deliveries", deliveries.len());
  }
}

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
  let busy = BusyActor::spawn(&kit, TestKitSettings::new().dilated(Duration::from_millis(200)), |_| ());

  // The 3s default would last for 15 deliveries.
  let failure =
    catch_unwind(AssertUnwindSafe(|| probe.within_max(Duration::from_millis(200), || probe.receive_message())))
      .expect_err("receive_message found a message although none was sent");

  assert!(panic_text(failure.as_ref()).contains("during receiveMessage"), "{}", panic_text(failure.as_ref()));
  busy.assert_used_up_one_wait();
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
  // No pause of the machine makes the empty block last an hour.
  probe(&kit).within(TestKitSettings::new().dilated(Duration::from_secs(3600)), Duration::from_secs(7200), || ());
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
  let step = TestKitSettings::new().dilated(Duration::from_millis(100));
  let busy = BusyActor::spawn(&kit, step, move |n| target.tell(n));

  // Two deliveries send at most the messages 0 and 1. Fishing that goes on ends at the next one.
  let failure = catch_unwind(AssertUnwindSafe(|| {
    probe.fish_for_message(Duration::from_millis(100), "", |n| match *n {
      | 0 | 1 => FishingOutcome::Continue,
      | _ => FishingOutcome::Fail("fishing went on past its timeout".to_owned()),
    })
  }))
  .expect_err("fishing completed although the fisher never completes");

  assert!(panic_text(failure.as_ref()).contains("during fishForMessage"), "{}", panic_text(failure.as_ref()));
  busy.assert_used_up_one_wait();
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
  let dilated = |millis| TestKitSettings::new().dilated(Duration::from_millis(millis));
  let busy = BusyActor::spawn(&kit, dilated(50), |_| ());
  let mut slow = true;

  // The first attempt leaves at most 50ms of the 300ms, which one delivery uses up. The 300ms
  // computed before the attempt would last for six.
  let outcome = catch_unwind(AssertUnwindSafe(|| {
    probe.await_assert(Duration::from_millis(300), dilated(600), || {
      if mem::take(&mut slow) {
        thread::sleep(dilated(250));
      }
      panic!("the assertion never holds");
    })
  }));

  assert!(outcome.is_err());
  busy.assert_used_up_one_wait();
}
