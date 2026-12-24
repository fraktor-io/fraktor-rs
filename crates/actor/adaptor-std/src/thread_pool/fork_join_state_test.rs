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

use std::sync::{Arc, Mutex};

use fraktor_actor_port::{executor::TaskPeekingMode, Runnable};

use super::{EnqueueAction, ForkJoinState};

fn fifo_state(workers: usize) -> ForkJoinState {
  ForkJoinState::with_peeking_mode(workers, TaskPeekingMode::Fifo)
}

#[test]
fn each_submission_of_a_burst_signals_a_sleeping_worker_of_its_own() {
  let mut state = fifo_state(4);
  (0..4).for_each(|slot| state.fall_asleep(slot));

  let signals: Vec<_> =
    (0..5).map(|_| matches!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Wake)).collect();

  assert_eq!(signals, [true, true, true, true, false]);
}

#[test]
fn a_left_over_signal_under_way_serves_the_next_submission() {
  let mut state = fifo_state(3);
  (0..3).for_each(|slot| state.fall_asleep(slot));
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Wake);
  state.wake_up();
  assert_eq!(state.enqueue_or_spawn(Some(0), Runnable::new(|| {})), EnqueueAction::Wake);
  assert!(state.claim(0).is_some());
  assert!(state.claim(0).is_some());

  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::None);
}

#[test]
fn a_pool_is_full_only_while_no_worker_is_free() {
  let mut state = fifo_state(2);
  assert!(!state.is_at_full_throttle(), "no thread has come for a task yet");
  state.arrive(0);
  assert!(!state.is_at_full_throttle(), "one thread has not come yet");
  state.arrive(1);
  state.arrive(1);
  assert!(state.is_at_full_throttle(), "both workers are awake");

  state.fall_asleep(1);
  assert!(!state.is_at_full_throttle(), "a worker sleeps");
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Wake);
  assert!(state.is_at_full_throttle(), "the signalled worker is on its way to the task");
  state.wake_up();
  assert!(state.is_at_full_throttle());

  state.shut_down();
  state.leave(1);
  assert!(!state.is_at_full_throttle(), "a thread has ended");
  state.arrive(1);
  assert!(state.is_at_full_throttle(), "another thread has come for the worker");
}

#[test]
fn enqueue_lazily_spawns_up_to_parallelism_and_reuses_left_slots() {
  let mut state = fifo_state(2);
  assert!(!state.has_live_worker());
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Spawn(0));
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Spawn(1));
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::None);

  state.arrive(0);
  state.arrive(1);
  while state.claim(0).is_some() {}
  state.leave(1);
  state.fall_asleep(0);
  // Wakes sleeping slot 0 first, then spawns slot 1 on burst.
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Wake);
  assert_eq!(state.enqueue_or_spawn(None, Runnable::new(|| {})), EnqueueAction::Spawn(1));
}

#[test]
fn lifo_peeking_mode_claims_newest_local_task_first() {
  let mut state = ForkJoinState::with_peeking_mode(1, TaskPeekingMode::Lifo);
  let order = Arc::new(Mutex::new(Vec::new()));
  for id in [1, 2, 3] {
    let order = Arc::clone(&order);
    state.enqueue_or_spawn(Some(0), Runnable::new(move || order.lock().unwrap().push(id)));
  }
  while let Some(task) = state.claim(0) {
    task.run();
  }
  assert_eq!(*order.lock().unwrap(), vec![3, 2, 1]);
}
