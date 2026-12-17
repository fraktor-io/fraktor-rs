// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/RestartCounterSpec.scala`
//! (Pekko v2.0.0) plus 1:1 MBT replay of `remote_restart_counter.qnt` and deterministic
//! `fraktor-remote-testkit` port tests (#550).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::time::Duration;

use fraktor_remote_kernel::kernel::artery::RestartCounter;
use fraktor_remote_kernel_domain::RestartWindow;
use fraktor_remote_port::{RemoteTimerPort, RemoteTransportPort, TimerKey};
use fraktor_remote_testkit::{FakeClock, FakeTimer, FakeTransport};
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[test]
fn count_max_restarts_within_duration() {
  let clock = FakeClock::new(0);
  let mut counter = RestartCounter::new(3, Duration::from_secs(3), clock);
  assert!(counter.restart());
  assert!(counter.restart());
  assert!(counter.restart());
  assert!(!counter.restart());
  assert_eq!(counter.count(), 4);
}

#[test]
fn allow_sporadic_restarts() {
  let clock = FakeClock::new(0);
  let mut counter = RestartCounter::new(3, Duration::from_millis(10), clock.clone());
  for _ in 1..=10 {
    assert!(counter.restart());
    clock.advance(Duration::from_millis(20));
  }
}

#[test]
fn reset_count_after_timeout() {
  let clock = FakeClock::new(0);
  let mut counter = RestartCounter::new(3, Duration::from_millis(500), clock.clone());
  assert!(counter.restart());
  assert!(counter.restart());
  assert_eq!(counter.count(), 2);
  clock.advance(Duration::from_millis(600));
  assert!(counter.restart());
  assert_eq!(counter.count(), 1);
}

#[test]
fn domain_window_saturates_count_at_u32_max() {
  let window = RestartWindow::new(3, 1_000, 0);
  let mut current = window;
  let (first, allowed) = current.record_restart(0);
  assert_eq!((first.count(), first.deadline_nanos(), allowed), (1, 1_000, true));
  current = first;
  let (expired, allowed) = current.record_restart(1_000);
  assert_eq!((expired.count(), expired.deadline_nanos(), allowed), (1, 2_000, true));
}

#[test]
fn fake_ports_are_deterministic_and_do_not_requeue_saturated_fixed_delay() {
  let clock = FakeClock::new(100);
  let mut timer = FakeTimer::new(clock.clone());
  timer.schedule_once(TimerKey::HandshakeTimeout, Duration::from_nanos(50));
  timer.schedule_with_fixed_delay(TimerKey::LivenessProbe, Duration::from_nanos(40));
  assert_eq!(timer.pending_count(), 2);
  clock.advance_nanos(40);
  assert_eq!(timer.fire_due(), vec![TimerKey::LivenessProbe]);
  assert_eq!(timer.next_deadline_nanos(TimerKey::LivenessProbe), Some(180));
  clock.advance_nanos(10);
  assert_eq!(timer.fire_due(), vec![TimerKey::HandshakeTimeout]);
  assert!(!timer.is_scheduled(TimerKey::HandshakeTimeout));
  timer.cancel(TimerKey::LivenessProbe);
  assert_eq!(timer.pending_count(), 0);

  // Fixed-delay timers whose next deadline saturates are never requeued.
  for (start_nanos, interval) in
    [(u64::MAX - 5, Duration::from_nanos(10)), (u64::MAX, Duration::from_nanos(1)), (0, Duration::MAX)]
  {
    clock.set_nanos(start_nanos);
    timer.schedule_with_fixed_delay(TimerKey::HandshakeRetry, interval);
    clock.set_nanos(u64::MAX);
    assert_eq!(timer.fire_due(), vec![TimerKey::HandshakeRetry]);
    assert!(!timer.is_scheduled(TimerKey::HandshakeRetry));
  }

  let mut transport = FakeTransport::new();
  transport.write(b"PEKK");
  transport.write(b"\x01");
  assert_eq!(transport.written_bytes(), b"PEKK\x01");
  assert_eq!(transport.written_chunks().len(), 2);
  transport.close();
  assert!(transport.is_closed());
  transport.write(b"dropped");
  assert_eq!(transport.take_written_bytes(), b"PEKK\x01");
}

fn state_json(now: u64, count: u32, allowed: bool) -> Value {
  json!({ "now": { "#bigint": now.to_string() }, "count": { "#bigint": count.to_string() }, "allowed": allowed })
}

struct Harness {
  clock: FakeClock,
  counter: RestartCounter<FakeClock>,
  allowed: bool,
}

impl Harness {
  fn new() -> Self {
    let clock = FakeClock::new(0);
    let counter = RestartCounter::new(0, Duration::ZERO, clock.clone());
    Self { clock, counter, allowed: true }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "initWith" => {
        let max_restarts: u32 = args[0].parse().expect("maxRestarts");
        let timeout_ms: u64 = args[1].parse().expect("timeout");
        self.clock = FakeClock::new(0);
        self.counter = RestartCounter::new(max_restarts, Duration::from_nanos(timeout_ms), self.clock.clone());
        self.allowed = true;
      },
      | "advance" => {
        let delta: u64 = args[0].parse().expect("delta");
        self.clock.advance_nanos(delta);
      },
      | "restart" | "restartWith" => {
        self.allowed = self.counter.restart();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    state_json(self.clock.now_nanos(), self.counter.count(), self.allowed)
  }
}

#[test]
fn remote_restart_counter_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_restart_counter_traces.json")) {
    if run.starts_with("bug") {
      continue;
    }
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_restart_counter_rejects_mutants() {
  let traces = load::<Value>(include_str!("remote_restart_counter_traces.json"));
  let cases = [
    (
      "bugNoResetOnExpiryTest",
      4,
      "restartWith(false, true, true)",
      state_json(150, 1, true),
      state_json(150, 3, false),
    ),
    ("bugResetToZeroTest", 3, "restartWith(true, false, true)", state_json(150, 1, true), state_json(150, 0, true)),
    ("bugStrictLimitTest", 2, "restartWith(true, true, false)", state_json(0, 2, true), state_json(0, 2, false)),
  ];
  for (run, exp_step, exp_act, exp_actual, exp_mutant) in cases {
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("mutant diverges");
    assert_eq!((diff.step, diff.action.as_str()), (exp_step, exp_act), "{run}");
    assert_eq!(diff.actual, exp_actual, "{run}: actual");
    assert_eq!(diff.expected, exp_mutant, "{run}: expected mutant");
  }
}
