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

use alloc::{boxed::Box, string::String, vec::Vec};
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, ScheduleError, SchedulerTask};
use fraktor_remote_kernel_domain::association_state::RemoteUidState;

use super::*;

const DELAY: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Booking(AtomicBool);

impl Cancellable for Booking {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

type Meanwhile = Box<dyn FnOnce() + Send>;

/// Lets another caller act once, after a task is scheduled and before its handle comes back.
struct Interrupted {
  meanwhile: LockCell<Option<Meanwhile>>,
  bookings: LockCell<Vec<Arc<Booking>>>,
}

impl Interrupted {
  fn book(&self) -> Arc<dyn Cancellable> {
    let booking = Arc::new(Booking::default());
    self.bookings.with(|bookings| bookings.push(Arc::clone(&booking)));
    if let Some(act) = self.meanwhile.with(Option::take) {
      act();
    }
    booking
  }

  fn cancelled(&self) -> Vec<bool> {
    self.bookings.with(|bookings| bookings.iter().map(|booking| booking.is_cancelled()).collect())
  }
}

impl Scheduler for Interrupted {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.book())
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.book())
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("no timer of an association has a fixed rate");
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

struct Nobody;

impl TimedAssociation for Nobody {
  fn last_used_nanos(&self) -> u64 {
    0
  }

  fn uid_state(&self) -> RemoteUidState {
    RemoteUidState::UidUnknown
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }
}

fn book_idle(timers: &AssociationTimers) {
  timers.book_idle((DELAY, DELAY), |_| {}, &(Arc::new(InlineTaskExecutor::new()) as Arc<dyn TaskExecutor>));
}

fn book_quarantined(timers: &AssociationTimers) {
  timers.book_quarantined(DELAY, |_| {}, &(Arc::new(InlineTaskExecutor::new()) as Arc<dyn TaskExecutor>));
}

/// Runs `book`, with `meanwhile` before the timer has its handle. Returns which bookings are cancelled.
fn interrupt(book: fn(&AssociationTimers), meanwhile: fn(&AssociationTimers)) -> (Arc<AssociationTimers>, Vec<bool>) {
  let timers = Arc::new(AssociationTimers::new());
  let other = Arc::clone(&timers);
  let act: Meanwhile = Box::new(move || meanwhile(&other));
  let scheduler = Arc::new(Interrupted {
    meanwhile: LockCell::new(SpinLockFactory.new_lock(), Some(act)),
    bookings: LockCell::new(SpinLockFactory.new_lock(), Vec::new()),
  });
  let association: Weak<Nobody> = Weak::new();
  timers.attach(Arc::clone(&scheduler) as Arc<dyn Scheduler>, association);
  book(&timers);
  (timers, scheduler.cancelled())
}

#[test]
fn a_timer_that_is_cancelled_while_it_is_booked_does_not_run() {
  assert_eq!(interrupt(book_idle, AssociationTimers::cancel_idle).1, [true]);
  assert_eq!(interrupt(book_idle, AssociationTimers::cancel_all).1, [true]);
  assert_eq!(interrupt(book_quarantined, AssociationTimers::cancel_quarantined).1, [true]);
  assert_eq!(interrupt(book_quarantined, AssociationTimers::cancel_all).1, [true]);
}

#[test]
fn a_cancelled_timer_leaves_the_other_one_alone() {
  assert_eq!(interrupt(book_idle, AssociationTimers::cancel_quarantined).1, [false]);
  assert_eq!(interrupt(book_quarantined, AssociationTimers::cancel_idle).1, [false]);
}

/// The idle timer that comes first stays, and the quarantine timer that comes last does.
#[test]
fn one_of_two_timers_that_are_booked_together_runs() {
  assert_eq!(interrupt(book_idle, book_idle).1, [true, false]);
  assert_eq!(interrupt(book_quarantined, book_quarantined).1, [true, false]);
}

#[test]
fn a_timer_can_be_booked_again_after_a_cancelled_booking() {
  let (timers, cancelled) = interrupt(book_idle, |timers| {
    timers.cancel_idle();
    book_idle(timers);
  });
  assert_eq!(cancelled, [true, false]);
  timers.cancel_all();
}
