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

mod run_queue_end_mbt_test;
mod run_queue_free_mbt_test;
mod run_queue_mbt_test;

use core::{num::NonZeroU32, pin::pin, time::Duration};

use fraktor_actor_port::Runnable;
use tokio::runtime::Builder;

use super::{Next, RunQueue, Sight};
use crate::{dispatcher::thread_starter::ThreadStarter, tests::in_a_child_process};

/// A queue that a thread can take over from its one worker.
fn rescuable() -> RunQueue {
  let runtime = Builder::new_current_thread().build().expect("a runtime");
  RunQueue::new(1, None).with_rescue(ThreadStarter::new(runtime.handle(), "rescue", None, NonZeroU32::MIN))
}

#[test]
fn a_worker_that_found_nothing_does_not_rest_after_the_end_of_the_runtime() {
  let queue = rescuable();
  assert!(matches!(queue.next(false), Next::Rest));
  queue.retire();
  assert!(!queue.rest(pin!(queue.call())), "nobody would ring for it");
  assert!(matches!(queue.next(false), Next::Leave));
}

#[test]
fn the_thread_takes_over_no_rest_and_no_run_of_the_workers() {
  let queue = rescuable();
  let mut call = pin!(queue.call());
  assert!(queue.rest(call.as_mut()));
  assert!(queue.leave().is_some(), "the runtime dropped the last worker while it rested");
  assert_eq!(queue.lock().resting, 0);

  let queue = rescuable();
  queue.push(Runnable::new(|| {})).unwrap_or_else(|_| panic!("the queue is open"));
  assert!(matches!(queue.next(false), Next::Run(_)));
  assert!(queue.leave().is_some(), "the runtime dropped the last worker after a run");
  assert!(!queue.is_at_full_throttle(), "the thread has not run a task yet");
}

#[test]
fn the_lookout_ends_once_a_thread_takes_over() {
  let queue = rescuable();
  queue.push(Runnable::new(|| {})).unwrap_or_else(|_| panic!("the queue is open"));
  assert_eq!(queue.watch(Duration::ZERO), Sight::Waiting);
  assert!(queue.leave().is_some());
  assert_eq!(queue.watch(Duration::ZERO), Sight::Over);
}

/// What a task holds may panic as it goes, which fails nobody in Pekko (#4089).
#[test]
fn the_tasks_that_nobody_ran_keep_their_panics_inside() {
  in_a_child_process(module_path!(), "the_tasks_that_nobody_ran_keep_their_panics_inside", |bombs| {
    let filled = || {
      let queue = RunQueue::new(1, None);
      for _ in 0..3 {
        let held = bombs.bomb();
        queue.push(Runnable::new(move || held.touch())).unwrap_or_else(|_| panic!("the queue is open"));
      }
      queue
    };
    bombs.go_with(3, filled);
    let queue = filled();
    bombs.go_off(3, || assert!(queue.leave().is_none(), "no thread takes the place of the last worker"));
  });
}
