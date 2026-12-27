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

//! Unit tests for [`TokioSignal`](super::TokioSignal) beyond the port's
//! contract.

use core::time::Duration;
use std::sync::Arc;
use std::thread;

use fraktor_actor_port::timed_wait::{CannotBlock, WaitOutcome};
use fraktor_actor_port::WakeSignal;
use tokio::runtime::Builder;
use tokio::spawn;

use crate::tests::dilated;

use super::TokioSignal;

mod tokio_signal_mbt_test;

#[test]
fn a_wait_with_the_longest_max_returns_at_once_for_a_raised_signal() {
  let signal = TokioSignal::new();

  signal.notify();
  assert!(signal.wait(Duration::MAX));
}

#[test]
fn a_timed_wait_outside_a_runtime_ends_with_the_raise_or_the_limit() {
  let signal = Arc::new(TokioSignal::new());
  assert_eq!(signal.wait_timeout(dilated(Duration::from_millis(5))), Ok(WaitOutcome::TimedOut));

  let notifier = Arc::clone(&signal);
  let raising = thread::spawn(move || notifier.notify());
  assert_eq!(signal.wait_timeout(dilated(Duration::from_secs(5))), Ok(WaitOutcome::Signaled));
  raising.join().unwrap();
}

#[test]
fn a_timed_wait_on_a_current_thread_runtime_takes_a_raise_and_refuses_to_block() {
  let signal = TokioSignal::new();
  let runtime = Builder::new_current_thread().build().unwrap();

  runtime.block_on(async {
    assert_eq!(signal.wait_timeout(Duration::MAX), Err(CannotBlock));
    signal.notify();
    assert_eq!(signal.wait_timeout(Duration::MAX), Ok(WaitOutcome::Signaled));
  });
}

#[test]
fn a_timed_wait_on_the_only_worker_lets_the_runtime_run_the_task_that_raises_the_signal() {
  let signal = Arc::new(TokioSignal::new());
  let runtime = Builder::new_multi_thread().worker_threads(1).build().unwrap();

  let waiter = Arc::clone(&signal);
  let waiting = runtime.spawn(async move {
    let notifier = Arc::clone(&waiter);
    spawn(async move { notifier.notify() });
    waiter.wait_timeout(dilated(Duration::from_secs(5)))
  });
  assert_eq!(runtime.block_on(waiting).unwrap(), Ok(WaitOutcome::Signaled));
}

#[test]
fn a_timed_wait_on_a_multi_thread_runtime_ends_with_the_limit_on_every_thread() {
  let runtime = Builder::new_multi_thread().worker_threads(1).build().unwrap();
  let wait = || TokioSignal::new().wait_timeout(dilated(Duration::from_millis(5)));

  let on_the_worker = runtime.spawn(async move { wait() });
  let on_a_blocking_thread = runtime.spawn_blocking(wait);
  runtime.block_on(async {
    assert_eq!(wait(), Ok(WaitOutcome::TimedOut));
    assert_eq!(on_the_worker.await.unwrap(), Ok(WaitOutcome::TimedOut));
    assert_eq!(on_a_blocking_thread.await.unwrap(), Ok(WaitOutcome::TimedOut));
  });
}
