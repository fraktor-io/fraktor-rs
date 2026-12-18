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

use crate::tests::dilated;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_port::QueueCondition;

use super::CondvarQueueCondition;

#[test]
fn a_signal_between_enroll_and_await_is_not_lost() {
  let condition = CondvarQueueCondition::new();
  let ticket = condition.enroll();
  condition.signal();
  condition.await_signal(ticket);
}

#[test]
fn signal_wakes_the_waiter_that_enrolled_first() {
  let condition = CondvarQueueCondition::new();
  let first = condition.enroll();
  let second = condition.enroll();
  condition.signal();
  assert!(condition.await_signal_for(first, dilated(Duration::from_secs(5))) > Duration::ZERO);
  assert_eq!(condition.await_signal_for(second, dilated(Duration::from_millis(20))), Duration::ZERO);
}

#[test]
fn signal_without_waiters_is_not_kept_for_a_later_waiter() {
  let condition = CondvarQueueCondition::new();
  condition.signal();
  let ticket = condition.enroll();
  assert_eq!(condition.await_signal_for(ticket, dilated(Duration::from_millis(20))), Duration::ZERO);
}

#[test]
fn signal_all_wakes_every_enrolled_waiter() {
  let condition = CondvarQueueCondition::new();
  let first = condition.enroll();
  let second = condition.enroll();
  condition.signal_all();
  condition.await_signal(first);
  condition.await_signal(second);
}

#[test]
fn a_waiter_whose_time_ran_out_leaves_the_waiters() {
  let condition = CondvarQueueCondition::new();
  let timed_out = condition.enroll();
  assert_eq!(condition.await_signal_for(timed_out, dilated(Duration::from_millis(10))), Duration::ZERO);
  let next = condition.enroll();
  condition.signal();
  condition.await_signal(next);
}

#[test]
fn await_signal_for_waits_out_its_timeout_without_a_signal() {
  let condition = CondvarQueueCondition::new();
  let ticket = condition.enroll();
  let start = Instant::now();
  assert_eq!(condition.await_signal_for(ticket, dilated(Duration::from_millis(30))), Duration::ZERO);
  assert!(start.elapsed() >= dilated(Duration::from_millis(30)));
}

#[test]
fn a_signal_from_another_thread_ends_the_wait() {
  let condition = Arc::new(CondvarQueueCondition::new());
  let ticket = condition.enroll();
  let signaller = Arc::clone(&condition);
  let handle = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(20)));
    signaller.signal();
  });
  assert!(condition.await_signal_for(ticket, dilated(Duration::from_secs(5))) > Duration::ZERO);
  handle.join().expect("the signalling thread");
}
