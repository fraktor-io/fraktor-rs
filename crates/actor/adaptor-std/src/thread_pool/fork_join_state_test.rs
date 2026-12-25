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

use std::{
  io,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_port::{executor::TaskPeekingMode, Runnable};

use super::ForkJoinState;

fn fifo_state(workers: usize) -> ForkJoinState {
  ForkJoinState::with_peeking_mode(workers, TaskPeekingMode::Fifo)
}

#[test]
fn each_submission_of_a_burst_signals_a_sleeping_worker_of_its_own() {
  let mut state = fifo_state(4);
  (0..4).for_each(|slot| state.fall_asleep(slot));

  let signals: Vec<_> = (0..5).map(|_| state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap()).collect();

  assert_eq!(signals, [true, true, true, true, false]);
}

#[test]
fn a_left_over_signal_under_way_serves_the_next_submission() {
  let mut state = fifo_state(3);
  (0..3).for_each(|slot| state.fall_asleep(slot));
  assert!(state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap());
  state.wake_up();
  assert!(state.submit(Some(0), Runnable::new(|| {}), |_| Ok(())).unwrap());
  assert!(state.claim(0).is_some());
  assert!(state.claim(0).is_some());

  assert!(!state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap());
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
  assert!(state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap());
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
  let mut spawned = Vec::new();
  assert!(!state.has_live_worker());
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert_eq!(spawned, vec![0, 1]);

  state.arrive(0);
  state.arrive(1);
  while state.claim(0).is_some() {}
  state.leave(1);
  state.fall_asleep(0);
  // Wakes sleeping slot 0 first, then spawns slot 1 on burst.
  assert!(state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert_eq!(spawned, vec![0, 1, 1]);
}

#[test]
fn failed_lazy_spawn_with_no_live_worker_rejects_exact_task_without_stranding() {
  let mut state = fifo_state(2);
  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  let rejected = state
    .submit(None, Runnable::new(move || flag.store(true, Ordering::SeqCst)), |_| {
      Err(io::Error::new(io::ErrorKind::WouldBlock, "thread limit"))
    })
    .unwrap_err();

  assert!(!state.has_live_worker());
  assert!(state.claim(0).is_none(), "no task should be stranded in the queue");
  rejected.into_task().run();
  assert!(ran.load(Ordering::SeqCst), "the exact submitted task was returned");
}

#[test]
fn lifo_peeking_mode_claims_newest_local_task_first() {
  let mut state = ForkJoinState::with_peeking_mode(1, TaskPeekingMode::Lifo);
  let order = Arc::new(Mutex::new(Vec::new()));
  for id in [1, 2, 3] {
    let order = Arc::clone(&order);
    state.submit(Some(0), Runnable::new(move || order.lock().unwrap().push(id)), |_| Ok(())).unwrap();
  }
  while let Some(task) = state.claim(0) {
    task.run();
  }
  assert_eq!(*order.lock().unwrap(), vec![3, 2, 1]);
}

#[test]
fn replacement_starting_after_panic_prevents_spurious_extra_worker_spawn() {
  let mut state = fifo_state(2);
  let mut spawned = Vec::new();
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  state.arrive(0);
  assert!(state.claim(0).is_some());

  assert!(state.replace(0, |slot| {
    spawned.push(slot);
    Ok(())
  }));
  // A single submission while the replacement is starting must not spawn slot 1.
  assert!(!state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap());
  assert_eq!(spawned, vec![0, 0]);
  state.arrive(0);
  assert!(state.claim(0).is_some());
}
