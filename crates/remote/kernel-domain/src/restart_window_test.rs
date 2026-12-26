// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::RestartWindow;

const TIMEOUT: u64 = 10;

/// `count` after `restart()` within the window, and the answer (`RestartCounter.scala:53,58`).
fn restarted(count: i32, max_restarts: i32) -> (i32, bool) {
  let window = RestartWindow { count, ..RestartWindow::new(max_restarts, TIMEOUT, 0) };
  let (next, allowed) = window.record_restart(1);
  assert_eq!(next, RestartWindow { count: next.count, ..window }, "only the count changes");
  (next.count(), allowed)
}

#[test]
fn count_wraps_like_an_int() {
  for (count, expected) in
    [(0, 1), (i32::MAX - 1, i32::MAX), (i32::MAX, i32::MIN), (i32::MIN, i32::MIN + 1), (-2, -1), (-1, 0)]
  {
    assert_eq!(restarted(count, 3).0, expected, "after {count}");
  }
}

#[test]
fn wrapped_count_is_within_every_limit() {
  for max_restarts in [i32::MIN, -1, 0, 3, i32::MAX] {
    assert_eq!(restarted(i32::MAX, max_restarts), (i32::MIN, true), "limit {max_restarts}");
  }
}

#[test]
fn restart_is_allowed_up_to_the_limit() {
  for (count, max_restarts, allowed) in [
    (0, i32::MIN, false),
    (0, -1, false),
    (0, 0, false),
    (0, 1, true),
    (1, 1, false),
    (i32::MAX - 1, i32::MAX - 1, false),
    (i32::MAX - 1, i32::MAX, true),
  ] {
    assert_eq!(restarted(count, max_restarts).1, allowed, "{count} + 1 <= {max_restarts}");
  }
}

#[test]
fn window_that_is_over_starts_again_with_one() {
  for (count, max_restarts, allowed) in [(i32::MIN, 0, false), (i32::MAX, 1, true), (5, -1, false)] {
    let window = RestartWindow { count, ..RestartWindow::new(max_restarts, TIMEOUT, 0) };
    let (next, answer) = window.record_restart(TIMEOUT + 1);
    assert_eq!((next.count(), next.deadline_nanos(), answer), (1, 2 * TIMEOUT + 1, allowed));
  }
}

/// `deadline.hasTimeLeft()` (`RestartCounter.scala:52`) is true at the deadline itself.
#[test]
fn window_includes_its_deadline() {
  let window = RestartWindow { count: 1, ..RestartWindow::new(1, TIMEOUT, 0) };
  let counted = |now| {
    let (next, allowed) = window.record_restart(now);
    (next.count(), next.deadline_nanos(), allowed)
  };
  assert_eq!(counted(TIMEOUT - 1), (2, TIMEOUT, false));
  assert_eq!(counted(TIMEOUT), (2, TIMEOUT, false));
  assert_eq!(counted(TIMEOUT + 1), (1, 2 * TIMEOUT + 1, true));
}
