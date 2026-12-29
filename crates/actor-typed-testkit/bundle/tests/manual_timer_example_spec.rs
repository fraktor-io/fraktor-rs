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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimerExampleSpec.scala`.

use std::time::Duration;

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

const SYSTEM_NAME: &str = "ManualTimerExampleSpec";

#[derive(Clone, Debug, PartialEq)]
struct Tick;

#[derive(Clone, Debug, PartialEq)]
struct Tock;

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Tick(i32),
  SlowThenBump(i32),
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Started,
  Tock(i32),
  SlowThenBumpAck,
}

/// Port of `ManualTimerExampleSpec`: `"A timer" must { "schedule non-repeated ticks" }`.
#[test]
fn a_timer_must_schedule_non_repeated_ticks() {
  let mut kit = ActorTestKit::with_setup(SYSTEM_NAME, ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe::<Tock>();
  let reply_to = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timer| {
    timer.start_single_timer("tick", Tick, Duration::from_millis(10)).expect("the scheduler takes the timer");
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |_: Tick| {
      reply_to.tell(Tock);
      Behaviors::same()
    })
  });

  kit.spawn(behavior);

  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

  manual_time.time_passes(Duration::from_millis(2));
  probe.expect_message(Tock);

  manual_time.expect_no_message_for(Duration::from_secs(10), &probe);

  kit.shutdown_test_kit();
}

/// Port of `ManualTimerExampleSpec`: `"A timer" must { "schedule repeated ticks" }`.
#[test]
fn a_timer_must_schedule_repeated_ticks() {
  let mut kit = ActorTestKit::with_setup(SYSTEM_NAME, ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe::<Tock>();
  let reply_to = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timer| {
    timer.start_timer_with_fixed_delay("tick", Tick, Duration::from_millis(10)).expect("the scheduler takes the timer");
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |_: Tick| {
      reply_to.tell(Tock);
      Behaviors::same()
    })
  });

  kit.spawn(behavior);

  for _ in 0..5 {
    manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

    manual_time.time_passes(Duration::from_millis(1));
    probe.expect_message(Tock);
  }

  kit.shutdown_test_kit();
}

/// Port of `ManualTimerExampleSpec`: `"A timer" must { "replace timer" }`.
#[test]
fn a_timer_must_replace_timer() {
  let mut kit = ActorTestKit::with_setup(SYSTEM_NAME, ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe_named::<Event>("evt");
  let interval = Duration::from_millis(10);
  let reply_to = probe.actor_ref().clone();
  let manual_time_in_actor = manual_time.clone();

  let behavior = Behaviors::with_timers(move |timer| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval).expect("the scheduler takes the timer");

    reply_to.tell(Event::Started);
    let reply_to = reply_to.clone();
    let manual_time_in_actor = manual_time_in_actor.clone();
    Behaviors::receive_message(move |command| match command {
      | Command::Tick(n) => {
        reply_to.tell(Event::Tock(n));
        Behaviors::same()
      },
      | Command::SlowThenBump(next_count) => {
        manual_time_in_actor.time_passes(interval);
        timer
          .start_timer_with_fixed_delay("T", Command::Tick(next_count), interval)
          .expect("the scheduler takes the timer");
        reply_to.tell(Event::SlowThenBumpAck);
        Behaviors::same()
      },
    })
  });

  let actor = kit.spawn(behavior);

  // Make sure we actually started the timer before we change the time.
  probe.expect_message(Event::Started);

  manual_time.time_passes(Duration::from_millis(11));
  probe.expect_message(Event::Tock(1));

  // Next Tick(1) enqueued in mailbox, but should be discarded because of new timer.
  actor.tell(Command::SlowThenBump(2));
  probe.expect_message(Event::SlowThenBumpAck);
  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

  manual_time.time_passes(Duration::from_millis(2));
  probe.expect_message(Event::Tock(2));

  kit.shutdown_test_kit();
}
