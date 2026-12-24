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

//! The count of a system's live work, and the callers that sleep until the
//! last of it is gone.

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::WakeSignal;
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::ReservationTracker;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::termination::{TerminationFuture, TerminationOutcome};
use crate::kernel::actor::Terminated;
use crate::kernel::executor::{NoOpBoundary, SettleAttention, ShardBoundary};
use crate::kernel::sync::{Arc, SpinLockFactory};

/// Counts how often it is raised, and keeps whether `end` was complete then.
struct Raised {
  times: AtomicUsize,
  end: TerminationFuture,
  after_the_end: AtomicBool,
}

impl Raised {
  fn times(&self) -> usize {
    self.times.load(Ordering::SeqCst)
  }
}

impl WakeSignal for Raised {
  fn notify(&self) {
    self.after_the_end.store(self.end.is_completed(), Ordering::SeqCst);
    self.times.fetch_add(1, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.times() > 0
  }
}

fn tracker() -> ReservationTracker {
  ReservationTracker::new(&SpinLockFactory, Arc::new(SettleAttention::new()))
}

/// The signal of a caller that has gone to sleep at `tracker` until `end`.
fn sleeper(tracker: &ReservationTracker, end: &TerminationFuture) -> Arc<Raised> {
  let raised = Arc::new(Raised { times: AtomicUsize::new(0), end: end.clone(), after_the_end: AtomicBool::new(false) });
  register(tracker, &raised);
  raised
}

fn register(tracker: &ReservationTracker, raised: &Arc<Raised>) {
  tracker.register(&(Arc::clone(raised) as Arc<dyn WakeSignal>));
}

fn outcome() -> TerminationOutcome {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Home")));
  let root = next_actor_ref(root, Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>));
  Ok(Terminated::new(root, true, true))
}

#[test]
fn only_the_last_piece_of_work_wakes_a_caller_that_waits() {
  let tracker = tracker();
  assert!(tracker.try_acquire() && tracker.try_acquire());
  let raised = sleeper(&tracker, &TerminationFuture::new());

  tracker.release();
  assert_eq!((tracker.live(), raised.times()), (1, 0), "a piece of work is left");

  tracker.release();
  assert_eq!((tracker.live(), raised.times()), (0, 1), "the last piece of work has ended");
}

#[test]
fn a_caller_that_was_woken_registers_again_to_be_woken_again() {
  let tracker = tracker();
  let raised = sleeper(&tracker, &TerminationFuture::new());

  tracker.wake();
  tracker.wake();
  assert_eq!(raised.times(), 1, "a caller that is awake is left alone");

  register(&tracker, &raised);
  register(&tracker, &raised);
  tracker.wake();
  assert_eq!(raised.times(), 2, "a caller that registers twice is woken once");
}

#[test]
fn a_caller_that_waits_no_more_is_not_woken_and_the_others_still_are() {
  let tracker = tracker();
  let end = TerminationFuture::new();
  let gone = sleeper(&tracker, &end);
  let stays = sleeper(&tracker, &end);

  tracker.forget(&(Arc::clone(&gone) as Arc<dyn WakeSignal>));
  tracker.wake();
  assert_eq!((gone.times(), stays.times()), (0, 1));
}

#[test]
fn the_last_piece_of_work_completes_the_end_before_it_wakes_a_caller() {
  let tracker = tracker();
  let end = TerminationFuture::new();
  assert!(tracker.try_acquire());
  let raised = sleeper(&tracker, &end);

  tracker.arm_completion(Some((end.clone(), outcome())));
  assert!(!end.is_completed() && raised.times() == 0, "a piece of work is left");
  assert!(!tracker.try_acquire(), "the end waits for no new work");
  assert_eq!(tracker.live(), 1, "refused work does not count");

  tracker.release();
  assert_eq!(raised.times(), 1);
  assert!(raised.after_the_end.load(Ordering::SeqCst), "the caller finds the end complete when it wakes");
}

#[test]
fn an_end_without_live_work_completes_at_once_before_it_wakes_a_caller() {
  let tracker = tracker();
  let end = TerminationFuture::new();
  let raised = sleeper(&tracker, &end);

  tracker.arm_completion(Some((end, outcome())));
  assert_eq!(raised.times(), 1);
  assert!(raised.after_the_end.load(Ordering::SeqCst), "the caller finds the end complete when it wakes");
}

/// A system whose `/` has failed closes like this (#2688).
#[test]
fn a_close_without_a_completion_wakes_a_caller_once_the_last_piece_of_work_has_ended() {
  let tracker = tracker();
  let end = TerminationFuture::new();
  assert!(tracker.try_acquire());
  let raised = sleeper(&tracker, &end);

  tracker.arm_completion(None);
  assert!(!tracker.is_closed() && raised.times() == 0, "a piece of work is left");
  assert!(!tracker.try_acquire(), "the end waits for no new work");

  tracker.release();
  assert!(tracker.is_closed(), "nothing more comes");
  assert_eq!(raised.times(), 1, "the caller looks again");
  assert!(!end.is_completed());
}
