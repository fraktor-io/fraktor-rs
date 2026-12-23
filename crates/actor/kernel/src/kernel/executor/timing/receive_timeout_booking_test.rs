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

use core::time::Duration;
use std::ptr;

use super::ReceiveTimeoutBooking;
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::sync::Arc;

/// A task that is told apart by its address.
struct Task(#[expect(dead_code, reason = "gives each task an address of its own")] u8);

impl Cancellable for Task {
  fn cancel(&self) -> bool {
    true
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

fn task() -> Arc<dyn Cancellable> {
  Arc::new(Task(0))
}

fn is(found: Option<Arc<dyn Cancellable>>, task: &Arc<dyn Cancellable>) -> bool {
  found.is_some_and(|found| ptr::addr_eq(Arc::as_ptr(&found), Arc::as_ptr(task)))
}

#[test]
fn a_thread_that_comes_back_late_gets_its_own_task_to_cancel() {
  let mut booking = ReceiveTimeoutBooking::default();
  let (late, _) = booking.book(Duration::from_secs(5));
  let (current, replaced) = booking.book(Duration::from_secs(1));
  assert!(replaced.is_none(), "the late thread has kept no task yet");
  let (late_task, current_task) = (task(), task());
  assert!(booking.keep(current, Arc::clone(&current_task)).is_none());

  assert!(is(booking.keep(late, Arc::clone(&late_task)), &late_task), "the late task is to be cancelled");
  let (_, replaced) = booking.book(Duration::from_millis(1));
  assert!(is(replaced, &current_task), "the task of the current look was kept");
}

#[test]
fn a_replaced_look_that_still_comes_leaves_the_booked_one() {
  let mut booking = ReceiveTimeoutBooking::default();
  let (replaced, _) = booking.book(Duration::from_secs(5));
  let (current, _) = booking.book(Duration::from_secs(1));

  assert!(booking.come(replaced).is_none());
  assert!(booking.covers(Duration::from_secs(1)), "the booked look is still to come");
  assert!(booking.come(current).is_some());
  assert!(!booking.covers(Duration::from_secs(1)));
  assert!(booking.come(current).is_none(), "a look comes once");
}

#[test]
fn a_look_that_came_before_its_task_was_kept_gives_the_task_back() {
  let mut booking = ReceiveTimeoutBooking::default();
  let (token, _) = booking.book(Duration::from_secs(1));
  assert!(booking.come(token).is_some());
  let own = task();

  assert!(is(booking.keep(token, Arc::clone(&own)), &own));
}

#[test]
fn a_booked_look_keeps_the_time_it_has_left_when_the_clock_is_replaced() {
  let second = Duration::from_secs(1);
  let mut booking = ReceiveTimeoutBooking::default();
  booking.move_clock(second, second * 100);
  assert!(!booking.covers(Duration::MAX), "nothing is booked");

  booking.book(second * 5);
  booking.move_clock(second * 2, second * 100);
  assert!(booking.covers(second * 103));
  assert!(!booking.covers(second * 102));
}
