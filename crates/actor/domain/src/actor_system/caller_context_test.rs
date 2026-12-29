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

use crate::actor_system::CallerContext;

const FLAGS: [bool; 2] = [false, true];

#[test]
fn only_a_confirmed_thread_on_a_boundary_that_permits_it_may_wait() {
  for answer in [None, Some(false), Some(true)] {
    for permits in FLAGS {
      let may_block = CallerContext::from_host(answer).may_block(permits);
      assert_eq!(may_block, answer == Some(true) && permits, "{answer:?} {permits}");
    }
  }
}

#[test]
fn ready_work_runs_on_no_worker_of_a_runtime_and_not_inside_the_system() {
  for answer in [None, Some(false), Some(true)] {
    for inside in FLAGS {
      let runs = CallerContext::from_host(answer).may_run_ready_work(inside);
      assert_eq!(runs, answer != Some(false) && !inside, "{answer:?} {inside}");
    }
  }
}
