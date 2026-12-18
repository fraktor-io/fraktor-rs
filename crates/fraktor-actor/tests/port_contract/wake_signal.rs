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

//! The contract of `WakeSignal`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::condvar::CondvarSignal;
#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::TokioSignal;
use fraktor_actor_port::WakeSignal;

contract_tests! {
  [
    a_notify_before_the_wait_is_not_lost,
    a_notify_from_another_thread_ends_the_wait,
    a_maximum_wait_ends_when_notified,
    a_wait_without_a_notify_times_out,
  ],
  adaptor_std => CondvarSignal::new(),
  #[cfg(feature = "tokio")]
  adaptor_tokio => TokioSignal::new(),
}

fn a_notify_before_the_wait_is_not_lost<S: WakeSignal>(new: impl Fn() -> S) {
  let signal = new();
  signal.notify();

  let started = Instant::now();
  assert!(signal.wait(TestTimeFactor::from_env().dilated(Duration::from_secs(5))));
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  assert!(!signal.wait(TestTimeFactor::from_env().dilated(Duration::from_millis(1))), "a wait takes the flag down");
}

fn a_notify_from_another_thread_ends_the_wait<S: WakeSignal + 'static>(new: impl Fn() -> S) {
  let signal = Arc::new(new());
  let notifier = Arc::clone(&signal);
  let started = Instant::now();
  let handle = thread::spawn(move || {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
    notifier.notify();
  });

  assert!(signal.wait(TestTimeFactor::from_env().dilated(Duration::from_secs(5))));
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_secs(2)),
    "the wait slept past the notify"
  );
  handle.join().expect("the notifying thread does not panic");
}

fn a_maximum_wait_ends_when_notified<S: WakeSignal + 'static>(new: impl Fn() -> S) {
  let signal = Arc::new(new());
  signal.notify();

  let waiter = Arc::clone(&signal);
  let (result_tx, result_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    for _ in 0..2 {
      result_tx.send(waiter.wait(Duration::MAX)).expect("the test receives the wait result");
    }
  });

  let result_timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  assert_eq!(result_rx.recv_timeout(result_timeout), Ok(true));
  assert_eq!(
    result_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(50))),
    Err(mpsc::RecvTimeoutError::Timeout)
  );
  signal.notify();
  assert_eq!(result_rx.recv_timeout(result_timeout), Ok(true));
  handle.join().expect("the waiting thread does not panic");
}

fn a_wait_without_a_notify_times_out<S: WakeSignal>(new: impl Fn() -> S) {
  let signal = new();
  let started = Instant::now();

  assert!(!signal.wait(TestTimeFactor::from_env().dilated(Duration::from_millis(20))));
  assert!(started.elapsed() >= TestTimeFactor::from_env().dilated(Duration::from_millis(20)));
}
