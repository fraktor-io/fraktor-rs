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

//! Unit tests for the standard host's contexts, time zone offsets, wait clock, wait signals and deadline timer.

use crate::tests::dilated;
use core::time::Duration;

use fraktor_actor_port::ExecutionHost;

use super::StdExecutionHost;

use std::{
  array::from_fn,
  env,
  process::Command,
  sync::mpsc::{self, RecvTimeoutError},
  thread,
};

// A thread gets its context at the first question (#2379) and keeps it, and no
// other thread has the same one.
#[test]
fn each_thread_keeps_a_context_of_its_own() {
  let ask_twice = || [StdExecutionHost.context_id(), StdExecutionHost.context_id()];

  let here = ask_twice();
  let there = thread::spawn(ask_twice).join().expect("the other thread");

  assert!(here[0].is_some());
  assert_eq!(here[0], here[1]);
  assert_eq!(there[0], there[1]);
  assert_ne!(here[0], there[0]);
}

#[test]
fn the_wait_clock_runs_forward_in_real_time() {
  let before = StdExecutionHost.wait_time().expect("the std host has a wait clock");
  thread::sleep(dilated(Duration::from_millis(5)));
  let after = StdExecutionHost.wait_time().expect("the std host has a wait clock");

  assert!(after >= before + Duration::from_millis(5), "{before:?} then {after:?}");
}

#[test]
fn a_wait_signal_keeps_a_raise_that_comes_before_the_wait() {
  let signal = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");

  signal.notify();

  assert!(signal.wait(dilated(Duration::from_secs(5))), "the earlier raise ends the wait at once");
  assert!(!signal.wait(dilated(Duration::from_millis(1))), "the wait lowered the signal");
}

#[test]
fn each_wait_gets_a_signal_of_its_own() {
  let first = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");
  let second = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");

  first.notify();

  assert!(!second.wait(dilated(Duration::from_millis(1))), "a raise of one wait's signal does not wake another");
  assert!(first.wait(dilated(Duration::from_millis(1))));
}

#[test]
fn std_host_provides_its_own_deadline_timer() {
  let host: &dyn ExecutionHost = &StdExecutionHost;
  let timer = host.deadline_timer().expect("std deadline timer");
  assert!(core::ptr::addr_eq(timer, host));
}

fn deadline_counts(cancelled: u8) -> [[usize; 2]; 3] {
  let host: &'static dyn ExecutionHost = &StdExecutionHost;
  let timer = host.deadline_timer().expect("std host timer");
  let (send, receive) = mpsc::channel();
  // The decision thread cannot claim a child until the parent returns.
  // This makes cancellation deterministic even at a zero delay.
  let parent = timer.schedule_after(
    Duration::ZERO,
    Box::new(move || {
      for index in 0_usize..3 {
        let event = send.clone();
        let stop = timer.schedule_after(
          Duration::ZERO,
          Box::new(move || {
            event.send(Some((index, 0_usize))).unwrap();
            Some(Box::new(move || event.send(Some((index, 1))).unwrap()))
          }),
        );
        if cancelled & (1 << index) != 0 {
          stop();
        }
      }
      send.send(None).unwrap();
      None
    }),
  );
  let mut counts = [[0_usize; 2]; 3];
  let mut submitted = false;
  // Each cancelled decision drops its sender when discarded. Every other
  // sender lives through delivery, so disconnection ends the observation.
  loop {
    match receive.recv_timeout(dilated(Duration::from_secs(5))) {
      | Ok(Some((index, phase))) => counts[index][phase] += 1,
      | Ok(None) => submitted = true,
      | Err(RecvTimeoutError::Disconnected) => break,
      | Err(RecvTimeoutError::Timeout) => panic!("deadline jobs did not finish for mask {cancelled}"),
    }
  }
  assert!(submitted);
  parent();
  counts
}

#[test]
fn optional_deadline_timer_runs_only_uncancelled_decisions_and_deliveries() {
  for cancelled in 0_u8..8 {
    let expected = from_fn(|index| [usize::from(cancelled & (1 << index) == 0); 2]);
    assert_eq!(deadline_counts(cancelled), expected, "mask {cancelled}");
    // A missing or extra cancellation of the first job must be observable.
    let inverted = deadline_counts(cancelled ^ 1);
    assert_ne!(inverted[0], expected[0], "mutated mask {cancelled}");
    assert_eq!(inverted[1..], expected[1..]);
  }
}

#[test]
fn utc_offset_follows_new_york_transitions_at_the_supplied_instant() {
  // Isolate TZ and the process-wide system time zone cache from other tests.
  if env::var_os("FRAKTOR_TZ_CHILD").is_none() {
    let output = Command::new(env::current_exe().unwrap())
      .args(["--exact", "std_execution_host::tests::utc_offset_follows_new_york_transitions_at_the_supplied_instant"])
      .env("FRAKTOR_TZ_CHILD", "1")
      .env("TZ", "America/New_York")
      .output()
      .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "child test process failed ({}):\n{stdout}\n{stderr}", output.status);
    assert!(stdout.contains("1 passed"), "child test did not run:\n{stdout}\n{stderr}");
    return;
  }

  for (millis, seconds) in [
    (-1, -18_000),
    // 2024-03-10 07:00 UTC
    (1_710_053_999_999, -18_000),
    (1_710_054_000_000, -14_400),
    // 2024-11-03 06:00 UTC
    (1_730_613_599_999, -14_400),
    (1_730_613_600_000, -18_000),
  ] {
    assert_eq!(StdExecutionHost.utc_offset_seconds(millis), Some(seconds), "{millis}");
  }
}

#[test]
fn utc_offset_is_unavailable_outside_the_timestamp_range() {
  for millis in [i64::MIN, i64::MAX] {
    assert_eq!(StdExecutionHost.utc_offset_seconds(millis), None);
  }
}
