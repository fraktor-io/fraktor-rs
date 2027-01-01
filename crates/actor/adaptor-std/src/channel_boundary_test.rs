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

//! Unit tests for [`ChannelBoundary`](super::ChannelBoundary).

use crate::tests::{dilated, in_a_child_process};
use core::time::Duration;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use fraktor_actor_port::Transport;

use super::ChannelBoundary;

#[test]
fn polling_an_idle_boundary_returns_none() {
  let boundary = ChannelBoundary::<u32>::new();

  assert!(boundary.poll().is_none());
}

#[test]
fn polling_within_returns_none_when_nothing_arrives() {
  let boundary = ChannelBoundary::<u32>::new();

  assert!(boundary.poll_within(dilated(Duration::from_millis(10))).is_none());
}

#[test]
fn a_posted_value_is_polled_once_and_clears_the_pending_count() {
  let boundary = ChannelBoundary::<u32>::new();

  boundary.post(7);
  assert!(boundary.has_pending());
  assert_eq!(boundary.poll(), Some(7));
  assert!(!boundary.has_pending());
  assert!(boundary.poll().is_none());
}

#[test]
fn a_closed_boundary_drops_what_is_posted_after_it_closed() {
  let boundary = ChannelBoundary::<u32>::new();

  boundary.post(1);
  boundary.close();
  boundary.post(2);
  assert_eq!(boundary.poll(), Some(1));
  assert!(boundary.poll().is_none());
  assert!(!boundary.has_pending());
}

// A long `poll_within` on one thread must not hold up the polls of another
// (#1015). The second poll runs on its own thread and reports back, so the test
// ends at its own deadline instead of waiting out the first poll; the first one
// is released by a post before anything is asserted.
fn poll_while_another_thread_waits(poll: impl FnOnce(&ChannelBoundary<u32>) -> Option<u32> + Send + 'static) {
  const DEADLINE: Duration = Duration::from_secs(10);
  let boundary = Arc::new(ChannelBoundary::<u32>::new());

  let (started_tx, started_rx) = mpsc::channel();
  let waiter = thread::spawn({
    let boundary = Arc::clone(&boundary);
    move || {
      started_tx.send(()).expect("the test waits for the start");
      boundary.poll_within(dilated(Duration::from_secs(60)))
    }
  });
  started_rx.recv().expect("the waiting thread starts");
  thread::sleep(dilated(Duration::from_millis(200)));

  let (polled_tx, polled_rx) = mpsc::channel();
  let poller = thread::spawn({
    let boundary = Arc::clone(&boundary);
    move || match polled_tx.send(poll(&boundary)) {
      | Ok(()) | Err(_) => {},
    }
  });
  let polled = polled_rx.recv_timeout(dilated(DEADLINE));

  boundary.post(7);
  let waited = waiter.join().expect("the waiting thread does not panic");
  poller.join().expect("the polling thread does not panic");

  assert_eq!(polled, Ok(None), "the second poll returns nothing within {DEADLINE:?} while the first one waits");
  assert_eq!(waited, Some(7), "the waiting poll takes the value posted to wake it");
}

#[test]
fn a_short_poll_within_keeps_its_max_while_another_thread_waits_long() {
  const MAX: Duration = Duration::from_millis(50);

  poll_while_another_thread_waits(|boundary| {
    let started = Instant::now();
    let polled = boundary.poll_within(dilated(MAX));
    assert!(started.elapsed() >= dilated(MAX), "the short poll waits its whole max");
    polled
  });
}

#[test]
fn a_poll_does_not_wait_for_another_thread_that_waits_long() {
  poll_while_another_thread_waits(|boundary| boundary.poll());
}

/// A value of the user may panic as it goes, which fails nobody in Pekko (#4089).
#[test]
fn the_values_that_nobody_took_keep_their_panics_inside() {
  in_a_child_process(module_path!(), "the_values_that_nobody_took_keep_their_panics_inside", |bombs| {
    bombs.go_with(3, || {
      let boundary = ChannelBoundary::new();
      (0..3).for_each(|_| boundary.post(bombs.bomb()));
      boundary
    });
  });
}
