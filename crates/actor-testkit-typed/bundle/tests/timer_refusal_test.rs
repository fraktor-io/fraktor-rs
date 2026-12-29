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

//! A typed timer that the scheduler refuses.
//!
//! In Pekko v2.0.0 the scheduler throws out of `startTimer` once the timer of
//! the same key is cancelled, and before the new one is added
//! (`actor/typed/internal/TimerSchedulerImpl.scala:112-138`,
//! `LightArrayRevolverScheduler.scala:242-253`). The cases are not counted in
//! the ledger.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_typed_kernel::behavior::{Behaviors, SupervisorStrategy};
use fraktor_actor_typed_kernel::timer::TimerScheduler;

use crate::support::SchedulerClock;

const PERIOD: Duration = Duration::from_millis(100);
const TOO_LONG: Duration = Duration::from_secs(1 << 40);

type Start = fn(&TimerScheduler<&'static str>) -> Result<(), ScheduleError>;

type IsExpected = fn(&ScheduleError) -> bool;

fn is_invalid_period(refusal: &ScheduleError) -> bool {
  matches!(refusal, ScheduleError::InvalidPeriod(_))
}

fn is_too_long(refusal: &ScheduleError) -> bool {
  matches!(refusal, ScheduleError::DelayTooLong(_))
}

#[test]
fn a_refused_start_returns_the_error_and_keeps_only_the_other_timer() {
  let starts: [(Start, IsExpected); 5] = [
    (|timers| timers.start_single_timer("k", "refused", TOO_LONG), is_too_long),
    (|timers| timers.start_timer_with_fixed_delay("k", "refused", Duration::ZERO), is_invalid_period),
    (|timers| timers.start_timer_with_fixed_delay_with_initial("k", "refused", PERIOD, TOO_LONG), is_too_long),
    (|timers| timers.start_timer_at_fixed_rate("k", "refused", Duration::ZERO), is_invalid_period),
    (|timers| timers.start_timer_at_fixed_rate_with_initial("k", "refused", PERIOD, TOO_LONG), is_too_long),
  ];
  for (index, (start, expected)) in starts.into_iter().enumerate() {
    let (kit, clock) = SchedulerClock::kit(&format!("TypedTimerRefusal{index}"));
    let probe = kit.create_test_probe::<String>();
    let monitor = probe.actor_ref().clone();
    kit.spawn(Behaviors::try_with_timers(move |timers: TimerScheduler<&'static str>| {
      timers.start_single_timer("other", "other", PERIOD)?;
      timers.start_single_timer("k", "replaced", PERIOD)?;
      let refusal = start(&timers).expect_err("the scheduler refuses the timer");
      let active = ["other", "k"].map(|key| timers.is_timer_active(key));
      monitor.tell(format!("{} {active:?}", expected(&refusal)));
      let monitor = monitor.clone();
      Ok(Behaviors::receive_message(move |message: &'static str| {
        monitor.tell(message.to_string());
        Behaviors::same()
      }))
    }));
    SchedulerClock::run_until_idle(&kit);
    probe.expect_message("true [true, false]".to_string());
    clock.elapse_and_run(&kit, PERIOD * 3);
    probe.expect_message("other".to_string());
    probe.expect_no_message_within(Duration::ZERO);
  }
}

#[test]
fn a_supervisor_decides_on_the_refusal_that_a_behavior_passes_on() {
  let (kit, _clock) = SchedulerClock::kit("TypedTimerRefusalSupervised");
  let probe = kit.create_test_probe::<&'static str>();
  let monitor = probe.actor_ref().clone();
  let failing = Behaviors::with_timers(move |timers: TimerScheduler<&'static str>| {
    let monitor = monitor.clone();
    monitor.tell("started");
    Behaviors::try_receive_message(move |message: &'static str| {
      if message == "refuse" {
        timers.start_timer_with_fixed_delay("k", "tick", Duration::ZERO)?;
      }
      monitor.tell(message);
      Ok(Behaviors::same())
    })
  });
  let actor = kit.spawn(Behaviors::supervise(failing).on_failure::<ScheduleError>(SupervisorStrategy::restart()));
  SchedulerClock::run_until_idle(&kit);
  probe.expect_message("started");

  actor.tell("refuse");
  actor.tell("next");
  SchedulerClock::run_until_idle(&kit);

  probe.expect_message("started");
  probe.expect_message("next");
  probe.expect_no_message_within(Duration::ZERO);
}
