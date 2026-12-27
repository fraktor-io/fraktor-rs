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

//! Unit tests for the condvar wake signal.

use crate::tests::dilated;
use crate::thread_pool::{ForkJoinConfig, ForkJoinExecutor};
use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use fraktor_actor_port::timed_wait::WaitOutcome;
use fraktor_actor_port::{DispatcherExecutor, Runnable, WakeSignal};

use super::CondvarSignal;

#[test]
fn a_notify_before_the_wait_is_not_lost() {
  let signal = CondvarSignal::new();
  signal.notify();

  let started = Instant::now();
  assert!(signal.wait(dilated(Duration::from_secs(5))));
  assert!(started.elapsed() < dilated(Duration::from_secs(1)));
  assert!(!signal.wait(dilated(Duration::from_millis(1))), "a wait takes the flag down");
}

#[test]
fn a_notify_from_another_thread_ends_the_wait() {
  let signal = Arc::new(CondvarSignal::new());
  let notifier = Arc::clone(&signal);
  let started = Instant::now();
  let handle = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(50)));
    notifier.notify();
  });

  assert!(signal.wait(dilated(Duration::from_secs(5))));
  assert!(started.elapsed() < dilated(Duration::from_secs(2)), "the wait slept past the notify");
  handle.join().unwrap();
}

#[test]
fn a_raised_signal_accepts_the_maximum_wait() {
  let signal = CondvarSignal::new();
  signal.notify();

  assert!(signal.wait(Duration::MAX));
  assert!(!signal.wait(Duration::ZERO));
}

#[test]
fn a_notify_from_another_thread_ends_the_maximum_wait() {
  let signal = Arc::new(CondvarSignal::new());
  let waiter = Arc::clone(&signal);
  let (result_tx, result_rx) = mpsc::channel();
  let handle = thread::spawn(move || result_tx.send(waiter.wait(Duration::MAX)).unwrap());

  assert_eq!(result_rx.recv_timeout(dilated(Duration::from_millis(50))), Err(mpsc::RecvTimeoutError::Timeout));
  signal.notify();
  assert_eq!(result_rx.recv_timeout(dilated(Duration::from_secs(5))), Ok(true));
  handle.join().unwrap();
}

#[test]
fn a_wait_without_a_notify_times_out() {
  let signal = CondvarSignal::new();
  let started = Instant::now();

  assert!(!signal.wait(dilated(Duration::from_millis(20))));
  assert!(started.elapsed() >= dilated(Duration::from_millis(20)));
}

#[test]
fn a_timed_wait_ends_when_the_signal_is_raised_before_the_limit() {
  let signal = Arc::new(CondvarSignal::new());
  let notifier = Arc::clone(&signal);
  let started = Instant::now();
  let handle = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(20)));
    notifier.notify();
  });

  assert_eq!(signal.wait_timeout(dilated(Duration::from_secs(5))), Ok(WaitOutcome::Signaled));
  assert!(started.elapsed() < dilated(Duration::from_secs(2)), "the wait slept past the notify");
  handle.join().unwrap();
}

#[test]
fn a_timed_wait_without_a_raise_ends_at_its_limit() {
  let signal = CondvarSignal::new();
  let limit = dilated(Duration::from_millis(20));
  let started = Instant::now();

  assert_eq!(signal.wait_timeout(limit), Ok(WaitOutcome::TimedOut));
  assert!(started.elapsed() >= limit);
}

#[test]
fn a_timed_wait_takes_a_raise_that_came_first() {
  let signal = CondvarSignal::new();
  signal.notify();

  assert_eq!(signal.wait_timeout(Duration::ZERO), Ok(WaitOutcome::Signaled));
  assert_eq!(signal.wait_timeout(Duration::ZERO), Ok(WaitOutcome::TimedOut), "the wait takes the flag down");
}

/// The pool has one worker, and the task that raises the signal is queued
/// behind the one that waits for it.
#[test]
fn a_timed_wait_on_the_only_worker_lets_the_pool_run_the_task_that_raises_the_signal() {
  let config =
    ForkJoinConfig::new(NonZeroUsize::MIN).with_max_pool_size(NonZeroUsize::new(2).unwrap()).with_minimum_runnable(1);
  let pool = Arc::new(ForkJoinExecutor::with_config("timed-wait", config));
  let signal = Arc::new(CondvarSignal::new());
  let (outcome_tx, outcome_rx) = mpsc::channel();

  let (waiter, inner) = (Arc::clone(&signal), Arc::clone(&pool));
  let waiting = Runnable::new(move || {
    let raise = Runnable::new(move || signal.notify());
    inner.execute(raise).unwrap_or_else(|_| panic!("the pool takes the raising task"));
    drop(inner);
    outcome_tx.send(waiter.wait_timeout(dilated(Duration::from_secs(2)))).unwrap();
  });
  pool.execute(waiting).unwrap_or_else(|_| panic!("the pool takes the waiting task"));

  let outcome = outcome_rx.recv_timeout(dilated(Duration::from_secs(10))).unwrap();
  assert_eq!(outcome, Ok(WaitOutcome::Signaled), "the raising task starved behind the wait");
}
