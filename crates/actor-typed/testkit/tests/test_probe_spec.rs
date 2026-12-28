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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/.../testkit/typed/scaladsl/TestProbeSpec.scala`.

use std::{
  panic::{self, AssertUnwindSafe},
  thread,
  time::Duration,
};

use fraktor_actor_typed_kernel::{behavior::Behaviors, timer::TimerScheduler};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome, TestKitSettings};

/// TestProbeSpec.scala L27: `shortDuration`.
const SHORT_DURATION: Duration = Duration::from_millis(80);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EventT {
  id: u64,
}

// TestProbeSpec.scala L51-55: "allow probing for actor stop when actor already stopped"
#[test]
fn allows_probing_for_actor_stop_when_actor_already_stopped() {
  let kit = ActorTestKit::new("TestProbeSpecAlreadyStopped");
  let probe = kit.create_test_probe::<()>();
  let actor_ref = kit.spawn(Behaviors::stopped::<()>());
  probe.expect_terminated(&actor_ref);
}

// TestProbeSpec.scala:57-69.
#[test]
fn allows_probing_for_actor_stop_when_actor_has_not_stopped_yet() {
  let kit = ActorTestKit::new("TestProbeSpecNotStoppedYet");
  let delay = kit.test_kit_settings().dilated(Duration::from_millis(40));
  let probe = kit.create_test_probe::<()>();
  let actor = kit.spawn(Behaviors::receive_message(move |()| {
    Behaviors::with_timers(move |timers: TimerScheduler<()>| {
      timers.start_single_timer("stop", (), delay).expect("the scheduler takes the timer");
      Behaviors::receive_message(|()| Behaviors::stopped())
    })
  }));

  actor.tell(());
  probe.expect_terminated_within(&actor, Duration::from_millis(500));
}

// TestProbeSpec.scala L71-84: "allow fishing for message"
#[test]
fn allows_fishing_for_message() {
  let kit = ActorTestKit::new("TestProbeSpecFish");
  let probe = kit.create_test_probe::<&'static str>();
  probe.actor_ref().tell("one");
  probe.actor_ref().tell("two");

  let result = probe.fish_for_message(SHORT_DURATION, "", |message| match *message {
    | "one" => FishingOutcome::Continue,
    | "two" => FishingOutcome::Complete,
    | other => panic!("MatchError: {other}"),
  });

  assert_eq!(result, vec!["one", "two"]);
}

// TestProbeSpec.scala L86-99: "allow failing when fishing for message"
#[test]
#[should_panic(expected = "not the fish I'm looking for, hint: ")]
fn allows_failing_when_fishing_for_message() {
  let kit = ActorTestKit::new("TestProbeSpecFishFail");
  let probe = kit.create_test_probe::<&'static str>();
  probe.actor_ref().tell("one");
  probe.actor_ref().tell("two");

  probe.fish_for_message(SHORT_DURATION, "", |message| match *message {
    | "one" => FishingOutcome::Continue,
    | "two" => FishingOutcome::Fail(String::from("not the fish I'm looking for")),
    | other => panic!("MatchError: {other}"),
  });
}

// TestProbeSpec.scala L101-110: "throw an AssertionError when the fishing probe times out"
#[test]
#[should_panic(expected = "during fishForMessage, seen messages [], hint: ")]
fn panics_when_the_fishing_probe_times_out() {
  let kit = ActorTestKit::new("TestProbeSpecFishTimeout");
  let sleep_duration = kit.test_kit_settings().dilated(Duration::from_millis(80));
  let probe = kit.create_test_probe::<&'static str>();

  probe.fish_for_message(Duration::from_millis(50), "", |_| {
    thread::sleep(sleep_duration);
    FishingOutcome::Complete
  });
}

// TestProbeSpec.scala L112-123: "fail for unknown message when fishing for messages"
#[test]
#[should_panic(expected = "Unexpected message \"two\" while fishing for messages, seen messages [\"one\"], hint: ")]
fn fails_for_unknown_message_when_fishing_for_messages() {
  let kit = ActorTestKit::new("TestProbeSpecFishPfUnknown");
  let probe = kit.create_test_probe::<&'static str>();
  probe.actor_ref().tell("one");
  probe.actor_ref().tell("two");

  probe.fish_for_message_pf(SHORT_DURATION, "", |message| match *message {
    | "one" => Some(FishingOutcome::Continue),
    | _ => None,
  });
}

// TestProbeSpec.scala L125-135: "time out when fishing for messages"
#[test]
#[should_panic(expected = "during fishForMessage, seen messages [\"one\"], hint: ")]
fn times_out_when_fishing_for_messages() {
  let kit = ActorTestKit::new("TestProbeSpecFishPfTimeout");
  let probe = kit.create_test_probe::<&'static str>();
  probe.actor_ref().tell("one");

  probe.fish_for_message_pf(SHORT_DURATION, "", |message| match *message {
    | "one" => Some(FishingOutcome::Continue),
    | _ => None,
  });
}

// TestProbeSpec.scala L137-147: "allow receiving several messages"
#[test]
fn allows_receiving_several_messages() {
  let kit = ActorTestKit::new("TestProbeSpecReceiveSeveral");
  let probe = kit.create_test_probe::<&'static str>();

  probe.actor_ref().tell("one");
  probe.actor_ref().tell("two");
  probe.actor_ref().tell("three");

  let result = probe.receive_messages(3);
  assert_eq!(result, vec!["one", "two", "three"]);
}

// TestProbeSpec.scala L149-157: "time out when not receiving several messages"
#[test]
#[should_panic(expected = "while expecting 3 messages (got 1)")]
fn times_out_when_not_receiving_several_messages() {
  let kit = ActorTestKit::new("TestProbeSpecReceiveSeveralTimeout");
  let probe = kit.create_test_probe::<&'static str>();
  probe.actor_ref().tell("one");

  probe.receive_messages_within(3, Duration::from_millis(50));
}

// TestProbeSpec.scala L159-167: "allow receiving one message of type TestProbe[M]"
#[test]
fn allows_receiving_one_message_of_type_test_probe() {
  let kit = ActorTestKit::new("TestProbeSpecReceiveOne");
  let probe = kit.create_test_probe::<EventT>();

  for id in 1..=10 {
    let event = EventT { id };
    probe.actor_ref().tell(event);
    assert_eq!(probe.receive_message(), event);
  }

  probe.expect_no_message();
}

// TestProbeSpec.scala L169-171: "timeout if expected single message is not received by a provided timeout"
#[test]
fn times_out_if_expected_single_message_is_not_received_by_provided_timeout() {
  let kit = ActorTestKit::new("TestProbeSpecTimeoutProvided");
  let probe = kit.create_test_probe::<EventT>();

  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    let _ = probe.receive_message_within(Duration::from_millis(50));
  }));
  assert!(result.is_err(), "receive_message_within must panic on timeout");
}

// TestProbeSpec.scala L173-178: "support watch and stop of probe"
#[test]
fn supports_watch_and_stop_of_probe() {
  let kit = ActorTestKit::new("TestProbeSpecWatchStop");
  let probe1 = kit.create_test_probe::<&'static str>();
  let probe2 = kit.create_test_probe::<&'static str>();

  probe1.stop();
  probe2.expect_terminated(probe1.actor_ref());
}

// TestProbeSpec.scala L205-207: "timeout if expected single message is not received by the default timeout"
#[test]
fn times_out_if_expected_single_message_is_not_received_by_default_timeout() {
  let kit = ActorTestKit::new("TestProbeSpecTimeoutDefault");
  // Dilate the 3s default single-expect timeout down to ~50ms (scaled by
  // FRAKTOR_TEST_TIME_FACTOR), mirroring TestProbeSpec.timeoutConfig
  // (`default-timeout = 100ms`).
  let settings = TestKitSettings::with_time_factor(kit.test_kit_settings().time_factor() / 60.0);
  let probe = TestProbe::<EventT>::with_settings(kit.system(), "timeout-probe", settings);

  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    let _ = probe.receive_message();
  }));
  assert!(result.is_err(), "receive_message must panic when default timeout elapses");
}
