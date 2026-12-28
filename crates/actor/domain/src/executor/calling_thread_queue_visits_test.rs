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

//! Unit tests for [`CallingThreadQueueVisits`](super::CallingThreadQueueVisits).

use crate::executor::CallingThreadQueueVisits as Visits;

const DEPARTED: Option<bool> = Some(false);

#[test]
fn only_the_drained_queue_of_a_departed_context_goes() {
  let noted = Visits::NONE.enter(1).leave();
  for is_live in [Some(true), None] {
    assert!(!noted.may_sweep(is_live));
    assert!(!noted.may_forget(noted, is_live, true));
  }
  assert!(noted.may_sweep(DEPARTED));
  assert!(noted.may_forget(noted, DEPARTED, true));
  assert!(!noted.may_forget(noted, DEPARTED, false));
}

#[test]
fn each_open_visit_keeps_the_queue() {
  let both = Visits::NONE.enter(1).enter(2);
  assert!(!both.may_sweep(DEPARTED));
  assert!(!both.leave().may_sweep(DEPARTED), "the other visit is still open");
  assert!(both.leave().leave().may_sweep(DEPARTED));
}

#[test]
fn a_visit_since_the_note_keeps_the_queue_also_when_it_has_ended() {
  let noted = Visits::NONE.enter(1).leave();
  let visited = noted.enter(Visits::number_after(1));
  assert!(!visited.may_forget(noted, DEPARTED, true));
  assert!(!visited.leave().may_forget(noted, DEPARTED, true));
}

#[test]
fn the_last_number_proves_nothing_and_a_count_of_zero_stays() {
  assert_eq!(Visits::number_after(u64::MAX), u64::MAX);
  let last = Visits::NONE.enter(u64::MAX).leave();
  assert!(!last.may_forget(last, DEPARTED, true), "two visits may share the last number");
  assert!(Visits::NONE.leave().may_sweep(DEPARTED), "nothing is open");
}

#[test]
fn a_sweep_starts_once_half_of_sixteen_or_more_queues_are_new() {
  assert!(!Visits::starts_sweep(15, 15));
  for (registered, half) in [(16, 8), (17, 9), (31, 16), (32, 16), (usize::MAX, usize::MAX / 2 + 1)] {
    for (new_queues, starts) in [(0, false), (1, false), (half - 1, false), (half, true), (registered, true)] {
      assert_eq!(Visits::starts_sweep(registered, new_queues), starts, "{new_queues} new of {registered}");
    }
  }
}
