// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the queue of a worker.

use std::sync::atomic::AtomicU8;

use fraktor_actor_port::Runnable;

use super::{PoolState, WorkerQueue};
use crate::tests::in_a_child_process;

/// What a task holds may panic as it goes, which fails nobody in Pekko (#4089).
#[test]
fn the_tasks_that_nobody_ran_keep_their_panics_inside() {
  in_a_child_process(module_path!(), "the_tasks_that_nobody_ran_keep_their_panics_inside", |bombs| {
    let running = AtomicU8::new(PoolState::Running as u8);
    let filled = || {
      let queue = WorkerQueue::new(3);
      for _ in 0..3 {
        let held = bombs.bomb();
        let pushed = queue.try_push_while_accepting(Runnable::new(move || held.touch()), &running);
        assert!(pushed.is_ok(), "there is room");
      }
      queue
    };
    bombs.go_with(3, filled);
    bombs.go_with(3, || filled().drain_all());
  });
}
