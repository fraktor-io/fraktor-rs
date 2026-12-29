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

//! Unit tests for [`QueueRescue`](super::QueueRescue).

use crate::executor::{QueueLeaveDecision, QueueRescue};

const ALL: [QueueRescue; 4] = [QueueRescue::Never, QueueRescue::Ready, QueueRescue::Retiring, QueueRescue::Reserved];

fn name(decision: QueueLeaveDecision) -> &'static str {
  match decision {
    | QueueLeaveDecision::LeaveToOthers => "leave to others",
    | QueueLeaveDecision::Rescue => "rescue",
    | QueueLeaveDecision::Close => "close",
  }
}

#[test]
fn only_an_open_queue_that_was_not_rescued_retires_its_workers() {
  let retires = |closed| ALL.map(|rescue| rescue.retire(closed).retires_workers(0));
  assert_eq!(retires(false), [false, true, true, false]);
  assert_eq!(retires(true), [false, false, true, false]);
}

#[test]
fn any_running_task_keeps_the_entered_workers_available() {
  for running in [1, usize::MAX] {
    assert_eq!(ALL.map(|rescue| rescue.retires_workers(running)), [false; 4]);
  }
}

#[test]
fn a_reserved_rescue_stays_reserved() {
  for closed in [false, true] {
    assert_eq!(ALL.map(|rescue| rescue.retire(closed).is_reserved()), [false, false, false, true]);
  }
}

#[test]
fn the_last_worker_asks_for_the_thread_once() {
  for (closed, waiting, expected) in [
    (false, 0, ["close", "rescue", "rescue", "close"]),
    (false, 1, ["close", "rescue", "rescue", "close"]),
    (true, 0, ["close"; 4]),
    (true, usize::MAX, ["close", "rescue", "rescue", "close"]),
  ] {
    let decisions = ALL.map(|rescue| name(rescue.leave(0, closed, waiting)));
    assert_eq!(decisions, expected, "closed: {closed}, {waiting} waiting");
    for others in [1, usize::MAX] {
      let decisions = ALL.map(|rescue| name(rescue.leave(others, closed, waiting)));
      assert_eq!(decisions, ["leave to others"; 4], "{others} others");
    }
  }
}
