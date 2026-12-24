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

//! Unit tests for the order, the cancels and the wakes of the deadline queue.

use core::time::Duration;
use std::time::Instant;

use super::{DeadlineQueue, Turn};

mod deadline_queue_mbt_test;

const MS: Duration = Duration::from_millis(1);

/// What a turn says, with `Ok` for a decision to run and `Err` for a sleep.
fn turn(queue: &mut DeadlineQueue<u32>, now: Instant) -> Result<u32, Option<Duration>> {
  match queue.turn(now) {
    | Turn::Run(decision) => Ok(decision),
    | Turn::Sleep(left) => Err(left),
  }
}

#[test]
fn decisions_run_in_the_order_of_their_time_and_then_of_their_arrival() {
  let base = Instant::now();
  let mut queue = DeadlineQueue::new();
  for (delay, decision) in [(MS, 3), (Duration::ZERO, 0), (Duration::ZERO, 1), (Duration::ZERO, 2)] {
    queue.push(base + delay, decision);
  }
  for decision in 0..3 {
    assert_eq!(turn(&mut queue, base), Ok(decision));
  }
  assert_eq!(turn(&mut queue, base), Err(Some(MS)), "the last one is not due");
  assert_eq!(turn(&mut queue, base + MS), Ok(3));
  assert_eq!(turn(&mut queue, base + MS), Err(None), "nothing waits");
}

#[test]
fn a_cancelled_decision_leaves_the_queue_once() {
  let base = Instant::now();
  let mut queue = DeadlineQueue::new();
  let (key, _) = queue.push(base + MS, 1);
  assert_eq!(queue.cancel(key), Some(1));
  assert_eq!(queue.cancel(key), None, "the second cancel finds nothing");
  assert!(queue.waiting.is_empty());
  assert_eq!(turn(&mut queue, base + MS), Err(None));
}

#[test]
fn a_decision_that_ran_cannot_be_cancelled() {
  let base = Instant::now();
  let mut queue = DeadlineQueue::new();
  let (key, _) = queue.push(base, 1);
  assert_eq!(turn(&mut queue, base), Ok(1));
  assert_eq!(queue.cancel(key), None);
}

#[test]
fn a_push_wakes_the_thread_only_for_a_time_before_the_one_it_sleeps_for() {
  let base = Instant::now();
  let mut queue = DeadlineQueue::new();
  assert!(!queue.push(base + 5 * MS, 1).1, "the thread has not looked yet, so it needs no wake");
  assert_eq!(turn(&mut queue, base), Err(Some(5 * MS)));
  assert!(!queue.push(base + 9 * MS, 2).1, "a later time can wait");
  assert!(!queue.push(base + 5 * MS, 3).1, "so can the same time");
  assert!(queue.push(base + 2 * MS, 4).1, "an earlier time wakes the thread");
  assert!(!queue.push(base + MS, 5).1, "one wake is enough until the thread looks again");
  assert_eq!(turn(&mut queue, base), Err(Some(MS)), "it then sleeps for the earliest");
}

#[test]
fn asks_that_are_replied_wake_the_thread_once() {
  let base = Instant::now();
  let mut queue = DeadlineQueue::new();
  assert_eq!(turn(&mut queue, base), Err(None));
  let mut wakes = 0;
  for ask in 0..1_000 {
    let (key, wake) = queue.push(base + 5_000 * MS + ask * MS, ask);
    wakes += u32::from(wake);
    if wake {
      assert_eq!(turn(&mut queue, base), Err(Some(5_000 * MS)));
    }
    assert_eq!(queue.cancel(key), Some(ask));
  }
  assert_eq!(wakes, 1, "the first ask wakes it, and the later ones come after what it sleeps for");
}
