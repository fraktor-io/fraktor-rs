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

//! Unit tests for [`CallingThreadLock`](super::CallingThreadLock).

#[cfg(feature = "test-support")]
mod refused_direct_call_test;

use std::{
  sync::mpsc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_domain::executor::CallingThreadLockDecision;
use portable_atomic::Ordering;

use super::CallingThreadLock;
use crate::kernel::{sync::Arc, tests::dilated};

#[test]
fn self_send_does_not_wait_and_returns_enqueue_only() {
  let lock = CallingThreadLock::new();
  assert!(lock.try_acquire(1));
  assert!(matches!(lock.decision(1, true), CallingThreadLockDecision::EnqueueOnly));
  lock.release(1);
  assert!(matches!(lock.decision(2, true), CallingThreadLockDecision::AcquireAndProcess));
}

#[test]
fn contending_sender_wakes_when_owner_releases_lock() {
  let lock = Arc::new(CallingThreadLock::new());
  assert!(lock.try_acquire(1));

  let waiter_lock = Arc::clone(&lock);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (acquired_tx, acquired_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    entered_tx.send(()).unwrap();
    loop {
      match waiter_lock.decision(2, true) {
        | CallingThreadLockDecision::AcquireAndProcess if waiter_lock.try_acquire(2) => {
          acquired_tx.send(()).unwrap();
          waiter_lock.release(2);
          break;
        },
        | CallingThreadLockDecision::AcquireAndProcess | CallingThreadLockDecision::WaitAndRetry => {
          waiter_lock.wait_for_release(2);
        },
        | CallingThreadLockDecision::EnqueueOnly | CallingThreadLockDecision::Done => {
          panic!("unexpected decision for contending sender");
        },
      }
    }
  });

  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("waiter thread entered");
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !lock.has_waiters.load(Ordering::SeqCst) && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  assert!(lock.has_waiters.load(Ordering::SeqCst), "waiter did not register a CompletionSignal");
  lock.release(1);
  acquired_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("waiter woke and acquired lock");
  handle.join().unwrap();
  assert!(!lock.has_waiters.load(Ordering::SeqCst), "waiter flag was not cleared after release");
}
