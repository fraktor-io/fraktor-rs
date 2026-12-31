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

//! Unit tests for the standard host's contexts, time zone offsets, wait clock and wait signals.

use crate::tests::dilated;
use core::time::Duration;

use fraktor_actor_port::ExecutionHost;

use super::StdExecutionHost;

use std::{
  cell::Cell,
  collections::BTreeSet,
  env,
  process::Command,
  sync::{
    mpsc::{channel, Sender},
    Barrier, Mutex,
  },
  thread, thread_local,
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

/// The proof of a thread stays the same and differs from that of every other living thread.
#[test]
fn each_living_thread_has_a_proof_of_its_own() {
  const THREADS: usize = 32;
  let number = || StdExecutionHost.unique_context_id().expect("a std thread proves its context").number();
  let (all_live, taken) = (Barrier::new(THREADS), Mutex::new(BTreeSet::from([number()])));
  let prove = || {
    let own = number();
    let is_new = taken.lock().expect("the numbers").insert(own);
    all_live.wait();
    (is_new, own == number())
  };

  thread::scope(|scope| {
    let threads: Vec<_> = (0..THREADS).map(|_| scope.spawn(prove)).collect();
    for thread in threads {
      assert_eq!(thread.join().expect("the thread ends"), (true, true), "a number of its own that stays");
    }
  });
}

/// A thread is live from its first question until it ends, whoever asks (#2882).
#[test]
fn a_thread_is_live_until_it_ends() {
  let (named, name) = channel();
  let (end, may_end) = channel::<()>();
  let thread = thread::spawn(move || {
    named.send(StdExecutionHost.context_id().expect("a std thread has a context")).expect("the test listens");
    may_end.recv().unwrap_or(());
  });
  let context = name.recv_timeout(dilated(Duration::from_secs(5))).expect("the thread names itself");

  assert_eq!(StdExecutionHost.is_context_live(context), Some(true));
  drop(end);
  thread.join().expect("the thread ends");
  assert_eq!(StdExecutionHost.is_context_live(context), Some(false));

  let here = StdExecutionHost.context_id().expect("a std thread has a context");
  assert_eq!(StdExecutionHost.is_context_live(here), Some(true));
}

/// The live set holds no trace of the threads that have ended, so it does not
/// grow with their number.
#[test]
fn ended_threads_leave_nothing_behind() {
  let ended: Vec<usize> = (0..200)
    .map(|_| thread::spawn(|| StdExecutionHost.context_id().expect("a context")).join().expect("the thread ends"))
    .collect();

  let live = super::live_threads().clone();
  assert!(ended.iter().all(|context| !live.contains(context)), "{ended:?} against {live:?}");
  assert!(ended.iter().all(|&context| StdExecutionHost.is_context_live(context) == Some(false)));
}

#[test]
fn a_number_that_names_no_thread_is_neither_live_nor_departed() {
  for context in [super::UNNAMED, usize::MAX - 1, usize::MAX] {
    assert_eq!(StdExecutionHost.is_context_live(context), None, "{context}");
  }
}

/// A destructor of the ending thread may ask for the first time, or again after
/// the thread counts as departed. It gets one name, and the name does not stay
/// among the live ones.
#[test]
fn a_thread_that_asks_while_it_ends_keeps_one_name_and_departs() {
  struct AsksAtTheEnd(Sender<[Option<usize>; 2]>);
  impl Drop for AsksAtTheEnd {
    fn drop(&mut self) {
      self.0.send([StdExecutionHost.context_id(), StdExecutionHost.context_id()]).unwrap_or(());
    }
  }
  thread_local! {
    static AT_THE_END: Cell<Option<AsksAtTheEnd>> = const { Cell::new(None) };
  }

  for asks_before in [None, Some(true), Some(false)] {
    let (asked, answers) = channel();
    let before = thread::spawn(move || {
      // The order of the two first uses decides which destructor runs first.
      let early = (asks_before == Some(true)).then(|| StdExecutionHost.context_id()).flatten();
      AT_THE_END.set(Some(AsksAtTheEnd(asked)));
      let late = (asks_before == Some(false)).then(|| StdExecutionHost.context_id()).flatten();
      early.or(late)
    })
    .join()
    .expect("the thread ends");

    let [first, again] = answers.recv_timeout(dilated(Duration::from_secs(5))).expect("the destructor asks");
    assert_eq!(first, again);
    assert!(asks_before.is_none() || first == before, "{asks_before:?}");
    let context = first.expect("a std thread has a context");
    assert_eq!(StdExecutionHost.is_context_live(context), Some(false), "{asks_before:?}");
  }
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

#[test]
fn a_captured_stack_trace_names_the_caller() {
  #[inline(never)]
  fn fail_here() -> Option<String> {
    StdExecutionHost.capture_stack_trace().map(|trace| trace.to_string())
  }

  let trace = fail_here().expect("the std host walks its stack");

  assert!(trace.contains("fail_here"), "{trace}");
}
