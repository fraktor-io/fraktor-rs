// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Deterministic typed timer testing examples using `ManualTime`.
//!
//! Teaches:
//! - Configuring `ActorTestKit::with_setup` with `ManualTime::config()` and obtaining the
//!   controller via `ManualTime::from_system`
//! - Advancing virtual time with `ManualTime::time_passes` and asserting silence with
//!   `ManualTime::expect_no_message_for` for single-shot and fixed-delay timers
//! - Replacing an active timer key while a stale tick is already queued in the mailbox
//!
//! The actors and protocols live in `fraktor_examples::typed_manual_time`, so the shared
//! library and these tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimerExampleSpec.scala`
//! (`#manual-scheduling-simple`).
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_manual_time_test`

use std::time::Duration;

use fraktor_examples::typed_manual_time::{
  repeated_tick_actor, replaceable_timer_actor, single_tick_actor, TimerCommand, TimerEvent, Tock,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

#[test]
fn schedule_non_repeated_ticks_with_manual_time() {
  let mut kit = ActorTestKit::with_setup("typed-manual-time-single", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe::<Tock>();

  drop(kit.spawn(single_tick_actor(Duration::from_millis(10), probe.actor_ref().clone())));

  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

  manual_time.time_passes(Duration::from_millis(2));
  probe.expect_message(Tock);

  manual_time.expect_no_message_for(Duration::from_secs(10), &probe);

  kit.shutdown_test_kit();
}

#[test]
fn schedule_repeated_ticks_with_manual_time() {
  let mut kit = ActorTestKit::with_setup("typed-manual-time-repeated", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe::<Tock>();

  drop(kit.spawn(repeated_tick_actor(Duration::from_millis(10), probe.actor_ref().clone())));

  for _ in 0..5 {
    manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

    manual_time.time_passes(Duration::from_millis(1));
    probe.expect_message(Tock);
  }

  kit.shutdown_test_kit();
}

#[test]
fn replace_timer_discards_stale_queued_tick() {
  let mut kit = ActorTestKit::with_setup("typed-manual-time-replace", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe_named::<TimerEvent>("evt");
  let interval = Duration::from_millis(10);
  let manual_time_in_actor = manual_time.clone();

  let actor = kit.spawn(replaceable_timer_actor(interval, probe.actor_ref().clone(), move || {
    manual_time_in_actor.time_passes(interval);
  }));

  probe.expect_message(TimerEvent::Started);

  manual_time.time_passes(Duration::from_millis(11));
  probe.expect_message(TimerEvent::Tock(1));

  actor.tell(TimerCommand::SlowThenBump(2));
  probe.expect_message(TimerEvent::SlowThenBumpAck);
  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

  manual_time.time_passes(Duration::from_millis(2));
  probe.expect_message(TimerEvent::Tock(2));

  kit.shutdown_test_kit();
}
