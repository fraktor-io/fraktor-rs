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

use fraktor_actor_port::Runnable;

use super::ForkJoinState;

#[test]
fn each_submission_of_a_burst_signals_a_sleeping_worker_of_its_own() {
  let mut state = ForkJoinState::new(4);
  (0..4).for_each(|slot| state.fall_asleep(slot));

  let signals: Vec<_> = (0..5).map(|_| state.enqueue(None, Runnable::new(|| {}))).collect();

  assert_eq!(signals, [true, true, true, true, false]);
}

#[test]
fn a_left_over_signal_under_way_serves_the_next_submission() {
  let mut state = ForkJoinState::new(3);
  (0..3).for_each(|slot| state.fall_asleep(slot));
  assert!(state.enqueue(None, Runnable::new(|| {})));
  state.wake_up();
  assert!(state.enqueue(Some(0), Runnable::new(|| {})));
  assert!(state.claim(0).is_some());
  assert!(state.claim(0).is_some());

  assert!(!state.enqueue(None, Runnable::new(|| {})));
}

#[test]
fn a_pool_is_full_only_while_no_worker_is_free() {
  let mut state = ForkJoinState::new(2);
  assert!(!state.is_at_full_throttle(), "no thread has come for a task yet");
  state.arrive(0);
  assert!(!state.is_at_full_throttle(), "one thread has not come yet");
  state.arrive(1);
  state.arrive(1);
  assert!(state.is_at_full_throttle(), "both workers are awake");

  state.fall_asleep(1);
  assert!(!state.is_at_full_throttle(), "a worker sleeps");
  assert!(state.enqueue(None, Runnable::new(|| {})));
  assert!(state.is_at_full_throttle(), "the signalled worker is on its way to the task");
  state.wake_up();
  assert!(state.is_at_full_throttle());

  state.shut_down();
  state.leave(1);
  assert!(!state.is_at_full_throttle(), "a thread has ended");
  state.arrive(1);
  assert!(state.is_at_full_throttle(), "another thread has come for the worker");
}
