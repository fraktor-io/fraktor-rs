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

use super::{PoolDrainDecision, PoolDrainInput};

/// A look that finds nothing.
const NOTHING: PoolDrainInput = PoolDrainInput {
  work_waits: false,
  inside_own_work: false,
  live_work: 0,
  in_flight_workers: 0,
  deferred_completions: 0,
  end_held: false,
  end_left: false,
  end_due: false,
  completed_since_drive: false,
};

/// The looks that find one thing only other contexts can end.
const HELD: [PoolDrainInput; 4] = [
  PoolDrainInput { live_work: 1, ..NOTHING },
  PoolDrainInput { in_flight_workers: 1, ..NOTHING },
  PoolDrainInput { deferred_completions: 1, ..NOTHING },
  PoolDrainInput { end_held: true, ..NOTHING },
];

#[test]
fn work_the_caller_runs_by_itself_comes_first() {
  for held in HELD {
    let look = PoolDrainInput { work_waits: true, ..held };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::DrainQueued);
    let look = PoolDrainInput { inside_own_work: true, end_left: true, ..look };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::DrainQueued);
  }
}

#[test]
fn what_only_other_contexts_can_end_is_waited_for() {
  for held in HELD {
    assert_eq!(PoolDrainDecision::decide(held), PoolDrainDecision::WaitForWorkers);
    let look = PoolDrainInput { end_due: true, completed_since_drive: true, ..held };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::WaitForWorkers, "a drive would find it held");
  }
}

#[test]
fn a_caller_inside_its_own_work_never_waits() {
  for held in HELD {
    let look = PoolDrainInput { inside_own_work: true, end_due: true, ..held };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::Idle);
  }
}

#[test]
fn what_an_unwound_call_left_is_driven_whatever_else_holds() {
  for held in HELD {
    let look = PoolDrainInput { end_left: true, ..held };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::Redrive);
    let look = PoolDrainInput { inside_own_work: true, ..look };
    assert_eq!(PoolDrainDecision::decide(look), PoolDrainDecision::Redrive);
  }
}

#[test]
fn something_that_ended_since_the_last_drive_is_driven_once_nothing_holds_the_end() {
  let due = PoolDrainInput { end_due: true, ..NOTHING };
  assert_eq!(PoolDrainDecision::decide(due), PoolDrainDecision::Redrive);
  let completed = PoolDrainInput { completed_since_drive: true, ..NOTHING };
  assert_eq!(PoolDrainDecision::decide(completed), PoolDrainDecision::Redrive);
}

#[test]
fn a_look_that_finds_nothing_is_idle() {
  assert_eq!(PoolDrainDecision::decide(NOTHING), PoolDrainDecision::Idle);
}
