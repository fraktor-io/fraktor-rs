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

use crate::actor_system::{SystemDropDecision, SystemDropInput, SystemRunner};

const FLAGS: [(bool, bool); 4] = [(false, false), (false, true), (true, false), (true, true)];

fn decide(runner: SystemRunner, (caller_may_block, inside_own_work): (bool, bool)) -> SystemDropDecision {
  SystemDropDecision::decide(SystemDropInput { runner, caller_may_block, inside_own_work })
}

#[test]
fn the_caller_waits_for_a_pool_only_where_it_may_and_the_pool_can_finish() {
  for flags in FLAGS {
    let waits = decide(SystemRunner::Pool, flags) == SystemDropDecision::WaitForPool;
    assert_eq!(waits, flags == (true, false), "{flags:?}");
  }
}

#[test]
fn a_pool_the_caller_cannot_wait_for_takes_the_system_over() {
  for flags in [(false, false), (false, true), (true, true)] {
    assert!(decide(SystemRunner::Pool, flags) == SystemDropDecision::HandOver, "{flags:?}");
  }
}

#[test]
fn a_driver_of_the_host_always_takes_the_system_over() {
  for flags in FLAGS {
    assert!(decide(SystemRunner::Host, flags) == SystemDropDecision::HandOver, "{flags:?}");
  }
}

#[test]
fn a_system_that_nothing_else_runs_ends_on_the_caller_which_waits_only_where_it_may() {
  for flags in FLAGS {
    let waits = flags == (true, false);
    assert!(decide(SystemRunner::Caller, flags) == SystemDropDecision::DriveHere { waits }, "{flags:?}");
  }
}
