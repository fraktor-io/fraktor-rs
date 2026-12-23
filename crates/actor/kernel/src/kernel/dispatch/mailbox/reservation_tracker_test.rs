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

//! The count of a system's live work.

use super::ReservationTracker;
use crate::kernel::actor::actor_system::termination::{TerminationFailure, TerminationFuture, TerminationOutcome};
use crate::kernel::sync::SpinLockFactory;

fn outcome() -> TerminationOutcome {
  Err(TerminationFailure::new("RootGuardianFailed", None))
}

#[test]
fn the_last_piece_of_work_completes_the_end() {
  let tracker = ReservationTracker::new(&SpinLockFactory);
  let end = TerminationFuture::new();
  assert!(tracker.try_acquire() && tracker.try_acquire());

  tracker.arm_completion(end.clone(), outcome());
  assert!(!tracker.try_acquire(), "the end waits for no new work");
  assert_eq!(tracker.live(), 2, "refused work does not count");

  tracker.release();
  assert!(!end.is_completed(), "a piece of work is left");

  tracker.release();
  assert_eq!(tracker.live(), 0);
  assert!(end.is_completed());
}

#[test]
fn an_end_without_live_work_completes_at_once() {
  let tracker = ReservationTracker::new(&SpinLockFactory);
  let end = TerminationFuture::new();

  tracker.arm_completion(end.clone(), outcome());
  assert!(end.is_completed());
}
