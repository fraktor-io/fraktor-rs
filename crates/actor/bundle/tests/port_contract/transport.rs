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

//! The contract of `Transport<E>`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::ChannelBoundary;
#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::TokioChannel;
use fraktor_actor_port::Transport;

contract_tests! {
  [
    polling_an_idle_transport_returns_none,
    polling_within_returns_none_when_nothing_arrives,
    a_posted_value_is_polled_once_and_clears_the_pending_count,
    a_closed_transport_drops_what_is_posted_after_it_closed,
    a_post_from_another_thread_ends_a_poll_within,
    two_waiting_polls_each_take_one_of_two_posts,
    a_short_poll_within_keeps_its_max_while_another_thread_waits_long,
    a_poll_does_not_wait_for_another_thread_that_waits_long,
  ],
  adaptor_std => ChannelBoundary::<u32>::new(),
  #[cfg(feature = "tokio")]
  adaptor_tokio => TokioChannel::<u32>::new(),
}

fn polling_an_idle_transport_returns_none<T: Transport<u32>>(new: impl Fn() -> T) {
  let transport = new();

  assert!(transport.poll().is_none());
}

fn polling_within_returns_none_when_nothing_arrives<T: Transport<u32>>(new: impl Fn() -> T) {
  let transport = new();
  let started = Instant::now();

  assert!(transport.poll_within(TestTimeFactor::from_env().dilated(Duration::from_millis(10))).is_none());
  assert!(
    started.elapsed() >= TestTimeFactor::from_env().dilated(Duration::from_millis(10)),
    "the poll waits its whole max"
  );
}

fn a_posted_value_is_polled_once_and_clears_the_pending_count<T: Transport<u32>>(new: impl Fn() -> T) {
  let transport = new();

  transport.post(7);
  assert!(transport.has_pending());
  assert_eq!(transport.poll(), Some(7));
  assert!(!transport.has_pending());
  assert!(transport.poll().is_none());
}

fn a_closed_transport_drops_what_is_posted_after_it_closed<T: Transport<u32>>(new: impl Fn() -> T) {
  let transport = new();

  transport.post(1);
  transport.close();
  transport.post(2);
  assert_eq!(transport.poll(), Some(1));
  assert!(transport.poll().is_none());
  assert!(!transport.has_pending());
}

fn a_post_from_another_thread_ends_a_poll_within<T: Transport<u32> + 'static>(new: impl Fn() -> T) {
  let transport = Arc::new(new());
  let poster = thread::spawn({
    let transport = Arc::clone(&transport);
    move || {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
      transport.post(7);
    }
  });
  let started = Instant::now();

  assert_eq!(transport.poll_within(TestTimeFactor::from_env().dilated(Duration::from_secs(10))), Some(7));
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_secs(5)),
    "the poll slept past the post"
  );
  poster.join().expect("the posting thread does not panic");
}

fn two_waiting_polls_each_take_one_of_two_posts<T: Transport<u32> + 'static>(new: impl Fn() -> T) {
  let transport = Arc::new(new());
  let (started_tx, started_rx) = mpsc::channel();
  let waiters: Vec<_> = (0..2)
    .map(|_| {
      let transport = Arc::clone(&transport);
      let started_tx = started_tx.clone();
      thread::spawn(move || {
        started_tx.send(()).expect("the test waits for the start");
        transport.poll_within(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
      })
    })
    .collect();
  for _ in 0..2 {
    started_rx.recv().expect("the waiting thread starts");
  }
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  let started = Instant::now();

  transport.post(1);
  transport.post(2);
  let mut taken = Vec::with_capacity(waiters.len());
  for waiter in waiters {
    taken.push(waiter.join().expect("the waiting thread does not panic"));
  }
  taken.sort_unstable();

  assert_eq!(taken, [Some(1), Some(2)], "each waiting poll takes one value");
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_secs(5)), "no poll waited out its max");
}

// A long `poll_within` on one thread must not hold up the polls of another
// (#1015). The second poll runs on its own thread and reports back, so the test
// ends at its own deadline instead of waiting out the first poll; the first one
// is released by a post before anything is asserted.
fn poll_while_another_thread_waits<T: Transport<u32> + 'static>(
  transport: T,
  poll: impl FnOnce(&T) -> Option<u32> + Send + 'static,
) {
  const DEADLINE: Duration = Duration::from_secs(10);
  let transport = Arc::new(transport);

  let (started_tx, started_rx) = mpsc::channel();
  let waiter = thread::spawn({
    let transport = Arc::clone(&transport);
    move || {
      started_tx.send(()).expect("the test waits for the start");
      transport.poll_within(TestTimeFactor::from_env().dilated(Duration::from_secs(60)))
    }
  });
  started_rx.recv().expect("the waiting thread starts");
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));

  let (polled_tx, polled_rx) = mpsc::channel();
  let poller = thread::spawn({
    let transport = Arc::clone(&transport);
    move || match polled_tx.send(poll(&transport)) {
      | Ok(()) | Err(_) => {},
    }
  });
  let polled = polled_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE));

  transport.post(7);
  let waited = waiter.join().expect("the waiting thread does not panic");
  poller.join().expect("the polling thread does not panic");

  assert_eq!(polled, Ok(None), "the second poll returns nothing within {DEADLINE:?} while the first one waits");
  assert_eq!(waited, Some(7), "the waiting poll takes the value posted to wake it");
}

fn a_short_poll_within_keeps_its_max_while_another_thread_waits_long<T: Transport<u32> + 'static>(new: impl Fn() -> T) {
  const MAX: Duration = Duration::from_millis(50);

  poll_while_another_thread_waits(new(), |transport| {
    let started = Instant::now();
    let polled = transport.poll_within(TestTimeFactor::from_env().dilated(MAX));
    assert!(started.elapsed() >= TestTimeFactor::from_env().dilated(MAX), "the short poll waits its whole max");
    polled
  });
}

fn a_poll_does_not_wait_for_another_thread_that_waits_long<T: Transport<u32> + 'static>(new: impl Fn() -> T) {
  poll_while_another_thread_waits(new(), |transport| transport.poll());
}
