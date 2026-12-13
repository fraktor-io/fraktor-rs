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

//! Unit tests for blocking on a future until a deadline.

use crate::tests::dilated;
use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use tokio::sync::Notify;

use super::{block_until, deadline_after};

mod tokio_wait_mbt_test;

#[test]
fn a_ready_future_returns_its_output_at_once() {
  let deadline = Instant::now() + dilated(Duration::from_secs(5));

  assert_eq!(block_until(async { 7 }, Some(deadline)), Some(7));
}

#[test]
fn a_passed_deadline_returns_none_even_for_a_ready_future() {
  assert_eq!(block_until(async { 7 }, Some(Instant::now())), None);
}

#[test]
fn a_future_that_never_completes_returns_none_at_the_deadline() {
  let notify = Notify::new();
  let max = dilated(Duration::from_millis(20));
  let started = Instant::now();

  assert_eq!(block_until(notify.notified(), Some(started + max)), None);
  assert!(started.elapsed() >= max);
}

#[test]
fn a_wake_from_another_thread_ends_the_block_before_the_deadline() {
  let notify = Arc::new(Notify::new());
  let notifier = Arc::clone(&notify);
  let started = Instant::now();
  let handle = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(50)));
    notifier.notify_one();
  });

  assert_eq!(block_until(notify.notified(), Some(started + dilated(Duration::from_secs(5)))), Some(()));
  assert!(started.elapsed() < dilated(Duration::from_secs(2)), "the block slept past the wake");
  handle.join().expect("the notifying thread does not panic");
}

#[test]
fn without_a_deadline_a_wake_from_another_thread_ends_the_block() {
  let notify = Arc::new(Notify::new());
  let notifier = Arc::clone(&notify);
  let handle = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(50)));
    notifier.notify_one();
  });

  assert_eq!(block_until(notify.notified(), None), Some(()));
  handle.join().expect("the notifying thread does not panic");
}

#[test]
fn a_max_beyond_an_instant_has_no_deadline() {
  assert_eq!(deadline_after(Duration::MAX), None);
  assert!(deadline_after(Duration::from_secs(1)).is_some());
}
