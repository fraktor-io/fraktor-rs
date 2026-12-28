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

use super::idle_ticks;

const TURN: u64 = 8;

#[test]
fn a_wheel_without_a_task_counts_every_tick_at_once() {
  assert_eq!(idle_ticks(0, TURN, None), 0);
  assert_eq!(idle_ticks(13, TURN, None), 13);
}

#[test]
fn a_wheel_with_a_task_counts_whole_turns_and_stops_before_the_turn_of_the_task() {
  for (behind, soonest, idle) in [(7, 100, 0), (8, 100, 8), (100, 7, 0), (100, 8, 8), (100, 23, 16), (23, 100, 16)] {
    assert_eq!(idle_ticks(behind, TURN, Some(soonest)), idle, "{behind} ticks behind, {soonest} ticks to a task");
  }
}

/// Steps a wheel of `TURN` buckets that holds one task, as the wheel itself
/// does, and returns the ticks it steps until it runs the task.
fn ticks_until_run(bucket: u64, mut count: u64) -> u64 {
  let mut tick = 0;
  loop {
    if tick % TURN == bucket {
      if count < TURN {
        return tick;
      }
      count -= TURN;
    }
    tick += 1;
  }
}

#[test]
fn counting_the_idle_ticks_at_once_leaves_a_task_due_at_the_same_tick() {
  for bucket in 0..TURN {
    for count in 0..5 * TURN {
      for behind in 0..7 * TURN {
        let idle = idle_ticks(behind, TURN, Some(count));
        let due = ticks_until_run(bucket, count);
        assert!(idle <= behind, "the wheel does not pass its clock");
        assert!(idle <= due, "the wheel does not pass the task");
        assert_eq!(
          idle + ticks_until_run(bucket, count - idle),
          due,
          "bucket {bucket}, count {count}, behind {behind}"
        );
      }
    }
  }
}
