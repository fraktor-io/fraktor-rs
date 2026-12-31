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

use std::{
  env,
  net::TcpStream,
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError},
    Arc,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use super::*;

/// Ten times the interval at which the listener once looked for a connection (#3904).
const IDLE: Duration = Duration::from_millis(100);
const LIMIT: Duration = Duration::from_secs(10);

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

/// One wait on a thread of its own, which has not ended for a while.
struct Waiting {
  listener: TcpListener,
  wait: Arc<ListenerWait>,
  ends: Receiver<Result<()>>,
  thread: JoinHandle<()>,
}

impl Waiting {
  fn start() -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let waits_for = listener.try_clone().expect("another handle of the listener");
    let (wait, (ended, ends)) = (Arc::new(ListenerWait::open().expect("two sockets")), channel());
    let waits = Arc::clone(&wait);
    let thread = thread::spawn(move || ended.send(waits.until_incoming(&waits_for)).expect("the test listens"));
    let idle = ends.recv_timeout(dilated(IDLE)).expect_err("a wait ends without a reason");
    assert_eq!(idle, RecvTimeoutError::Timeout, "the thread has ended");
    Self { listener, wait, ends, thread }
  }

  /// The wait ends after `reason`.
  fn assert_ends_after<T>(self, reason: impl FnOnce(&TcpListener, &ListenerWait) -> T) {
    let _kept = reason(&self.listener, &self.wait);
    self.ends.recv_timeout(dilated(LIMIT)).expect("nothing wakes the thread").expect("the wait succeeds");
    self.thread.join().expect("the wait does not panic");
  }
}

#[test]
fn a_connection_ends_a_wait() {
  Waiting::start()
    .assert_ends_after(|listener, _| TcpStream::connect(listener.local_addr().expect("an address")).expect("connect"));
}

/// A child process that starts at the wrong moment inherits such a copy.
#[test]
fn the_end_reaches_a_wait_although_a_copy_of_the_waker_is_open() {
  Waiting::start().assert_ends_after(|_, wait| {
    let copy = wait.waker.try_clone().expect("a copy");
    wait.end();
    copy
  });
}

/// The end of a listener is not missed by a thread that waits after it, and a second end changes nothing.
#[test]
fn the_end_reaches_every_later_wait() {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let wait = ListenerWait::open().expect("two sockets");
  for _ in 0..2 {
    wait.end();
    wait.until_incoming(&listener).expect("the wait succeeds");
  }
}
