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

//! Unit tests for [`is_served_before`](super::is_served_before).

use crate::executor::is_served_before;

const OUTSIDE: Option<usize> = None;

#[test]
fn the_older_task_goes_first_whoever_owns_the_queue() {
  for (older, younger) in [(0, 1), (3, 4), (u64::MAX - 1, u64::MAX)] {
    for (peer, other) in [(OUTSIDE, Some(0)), (Some(0), OUTSIDE), (Some(1), Some(0)), (Some(0), Some(1))] {
      assert!(is_served_before((older, peer), (younger, other), 0), "{peer:?} at {older}, {other:?} at {younger}");
      assert!(!is_served_before((younger, other), (older, peer), 0), "{other:?} at {younger}, {peer:?} at {older}");
    }
  }
}

#[test]
fn the_outside_queue_goes_before_every_worker_with_an_equally_old_task() {
  for (peer, served) in [(0, 0), (0, usize::MAX), (usize::MAX, 0), (usize::MAX, usize::MAX)] {
    assert!(is_served_before((2, OUTSIDE), (2, Some(peer)), served), "worker {peer} after {served}");
    assert!(!is_served_before((2, Some(peer)), (2, OUTSIDE), served), "worker {peer} after {served}");
  }
}

#[test]
fn workers_with_equally_old_tasks_go_round_after_the_one_served_last() {
  let round_after = |served| {
    let peers = [0, 1, 2, 3];
    let mut round = [usize::MAX; 4];
    for peer in peers {
      let earlier = |other: &usize| is_served_before((1, Some(*other)), (1, Some(peer)), served);
      round[peers.into_iter().filter(earlier).count()] = peer;
    }
    round
  };
  assert_eq!(round_after(0), [1, 2, 3, 0]);
  assert_eq!(round_after(1), [2, 3, 0, 1]);
  assert_eq!(round_after(3), [0, 1, 2, 3]);
  assert_eq!(round_after(usize::MAX), [0, 1, 2, 3]);
}

#[test]
fn no_queue_goes_before_itself() {
  for peer in [OUTSIDE, Some(0), Some(usize::MAX)] {
    assert!(!is_served_before((u64::MAX, peer), (u64::MAX, peer), 0), "{peer:?}");
  }
}
