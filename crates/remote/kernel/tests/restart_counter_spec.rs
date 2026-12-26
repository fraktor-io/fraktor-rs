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
//! (Pekko v2.0.0), the edge of its deadline (#3019), and deterministic
//! `fraktor-remote-testkit` port tests (#550).

mod support {
  mod quint_replay;
  mod thread_clock;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed};
  pub(super) use thread_clock::ThreadClock;
}

mod restart_counter {
  mod replay;
}

use std::time::Duration;

use fraktor_remote_kernel::kernel::artery::RestartCounter;
use fraktor_remote_port::{RemoteTimerPort, RemoteTransportPort, TimerKey};
use fraktor_remote_testkit::{FakeClock, FakeTimer, FakeTransport};
use support::ThreadClock;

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

/// `deadline.hasTimeLeft()` (`RestartCounter.scala:52`) is true at the deadline itself.
#[test]
fn a_restart_at_the_deadline_belongs_to_the_window() {
  ThreadClock::set(0);
  let mut counter = RestartCounter::new(1, Duration::from_nanos(5), ThreadClock);
  assert!(counter.restart());
  ThreadClock::set(5);
  assert!(!counter.restart(), "at the deadline");
  ThreadClock::set(6);
  assert!(counter.restart(), "after the deadline");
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
