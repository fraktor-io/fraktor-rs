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
  ops::{Deref, DerefMut},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_port::{executor::TaskPeekingMode, RejectedExecution, Runnable};

use super::{
  super::{fork_join_decision::calls_for_worker, pool_gate::PoolGate, task_queues::TaskQueues},
  effective_limit, ForkJoinState,
};

/// The state, the queues, and the gate of a pool without threads. It takes the
/// steps of the executor one at a time.
struct Pool {
  state: ForkJoinState,
  queues: TaskQueues,
  gate: PoolGate,
}

impl Pool {
  fn with_limits(parallelism: usize, max_pool_size: usize, minimum_runnable: usize, mode: TaskPeekingMode) -> Self {
    let state = ForkJoinState::with_limits(parallelism, max_pool_size, minimum_runnable);
    let gate = PoolGate::new(&state.view());
    Self { state, queues: TaskQueues::new(parallelism, mode), gate }
  }

  /// Every task that waits, in the lanes of `slots` and outside.
  fn waiting(&self) -> usize {
    self.queues.waiting(0..self.state.slots.len())
  }

  fn submit(
    &mut self,
    origin: Option<usize>,
    task: Runnable,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> Result<bool, RejectedExecution> {
    self.gate.publish(&self.state.view());
    let queued = self.queues.push(origin, task, &self.gate).map_err(RejectedExecution::new)?;
    let before = (self.state.signalled, self.state.starting);
    let summoned = self.state.summon(queued.waiting, start);
    let calls = calls_for_worker(&queued.view, queued.waiting);
    let found = summoned.is_err() || before != (self.state.signalled, self.state.starting);
    assert!(calls || !found, "the gate kept a submission from a worker");
    summoned.map_err(|error| {
      let task = self.queues.queue(origin).lock().withdraw(queued.stamp).expect("nobody else claims");
      RejectedExecution::new(task).with_cause(Box::new(error))
    })
  }

  fn claim(&mut self, slot: usize) -> Option<Runnable> {
    self.gate.publish(&self.state.view());
    self.queues.claim(slot, &self.gate)
  }

  fn leave(&mut self, slot: usize) {
    let waiting = self.waiting();
    self.state.leave(slot, waiting);
  }

  fn retire_surplus(&mut self, slot: usize) -> bool {
    let waiting = self.waiting();
    self.state.leave(slot, waiting);
    self.state.summon(waiting, |_| panic!("a surplus pool starts no thread")).unwrap()
  }

  fn replace(&mut self, slot: usize, start: impl FnOnce(usize) -> io::Result<()>) -> (bool, bool) {
    let waiting = self.waiting();
    self.state.replace(slot, waiting, start)
  }

  fn enter_blocking(&mut self, slot: usize, start: impl FnOnce(usize) -> io::Result<()>) -> bool {
    let waiting = self.waiting();
    self.state.enter_blocking(slot, waiting, start)
  }
}

impl Deref for Pool {
  type Target = ForkJoinState;

  fn deref(&self) -> &ForkJoinState {
    &self.state
  }
}

impl DerefMut for Pool {
  fn deref_mut(&mut self) -> &mut ForkJoinState {
    &mut self.state
  }
}

fn fifo_state(workers: usize) -> Pool {
  Pool::with_limits(workers, workers.max(0x7fff), 1, TaskPeekingMode::Fifo)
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
fn a_blocked_worker_does_not_count_toward_full_throttle() {
  let mut state = fifo_state(2);
  state.arrive(0);
  state.arrive(1);
  assert!(state.is_at_full_throttle(), "both workers run");

  state.enter_blocking(0, |_| Ok(()));
  assert!(!state.is_at_full_throttle(), "one of two workers is blocked");
  state.enter_blocking(1, |_| Ok(()));
  assert!(!state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap());
  state.arrive(2);
  assert!(!state.is_at_full_throttle(), "only the compensating worker runs");

  state.exit_blocking(0);
  assert!(state.is_at_full_throttle(), "two workers run beside a blocked one");
  state.fall_asleep(2);
  assert!(!state.is_at_full_throttle(), "one worker sleeps and one is blocked");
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
  let mut state = Pool::with_limits(1, 0x7fff, 1, TaskPeekingMode::Lifo);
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

  assert_eq!(
    state.replace(0, |slot| {
      spawned.push(slot);
      Ok(())
    }),
    (true, false)
  );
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

#[test]
fn managed_blocking_compensates_up_to_max_pool_size_and_retires_surplus() {
  let mut state = Pool::with_limits(1, 3, 1, TaskPeekingMode::Fifo);
  let mut spawned = Vec::new();
  state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  state.arrive(0);
  assert!(state.claim(0).is_some());

  // Submit a second task while slot 0 is running: stays at parallelism 1.
  state
    .submit(Some(0), Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  assert_eq!(spawned, vec![0]);
  assert_eq!(state.effective_limit(), 1);

  // Slot 0 enters blocking: effective_limit rises to 2 and slot 1 spawns.
  assert!(!state.enter_blocking(0, |slot| {
    spawned.push(slot);
    Ok(())
  }));
  assert_eq!(state.effective_limit(), 2);
  assert_eq!(spawned, vec![0, 1]);

  state.arrive(1);
  assert!(state.claim(1).is_some());

  // Slot 1 submits task 3 and enters blocking: effective_limit rises to 3, slot 2 spawns.
  state
    .submit(Some(1), Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  assert!(!state.enter_blocking(1, |slot| {
    spawned.push(slot);
    Ok(())
  }));
  assert_eq!(state.effective_limit(), 3);
  assert_eq!(spawned, vec![0, 1, 2]);

  state.arrive(2);
  assert!(state.claim(2).is_some());

  // Slot 2 submits task 4 and enters blocking: capped at max_pool_size = 3.
  state
    .submit(Some(2), Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  assert!(!state.enter_blocking(2, |slot| {
    spawned.push(slot);
    Ok(())
  }));
  assert_eq!(state.effective_limit(), 3);
  assert_eq!(spawned, vec![0, 1, 2]);

  // All workers exit blocking: effective_limit drops back to 1 and surplus workers retire.
  assert!(!state.exit_blocking(2));
  assert!(!state.exit_blocking(1));
  assert!(!state.exit_blocking(0));
  assert_eq!(state.effective_limit(), 1);
  assert!(state.is_surplus());

  assert!(!state.retire_surplus(2));
  assert!(state.is_surplus());
  assert!(!state.retire_surplus(1));
  assert!(!state.is_surplus());
  assert!(state.claim(0).is_some());
}

#[test]
fn the_effective_limit_covers_the_zero_and_the_largest_counts() {
  const MAX: usize = usize::MAX;
  for (parallelism, max_pool_size, minimum_runnable, blocked, expected) in [
    // No worker is blocked, or compensation is disabled.
    (4, 8, 2, 0, 4),
    (4, 8, 0, 3, 4),
    (0, 8, 2, 3, 0),
    // Compensation starts when fewer than `minimum_runnable` workers are left.
    (4, 8, 2, 2, 4),
    (4, 8, 2, 3, 5),
    // `minimum_runnable` counts up to `parallelism`.
    (2, 8, 9, 1, 3),
    // `max_pool_size` caps the sum, also when that saturates.
    (4, 8, 2, 6, 8),
    (4, 8, 2, 7, 8),
    (1, 8, 1, MAX, 8),
    (MAX, MAX, MAX, MAX, MAX),
    (1, MAX, 1, MAX - 1, MAX),
  ] {
    assert_eq!(
      effective_limit(parallelism, max_pool_size, minimum_runnable, blocked),
      expected,
      "parallelism {parallelism}, max {max_pool_size}, minimum {minimum_runnable}, blocked {blocked}"
    );
  }
}

#[test]
fn minimum_runnable_zero_disables_compensation() {
  let mut state = Pool::with_limits(1, 4, 0, TaskPeekingMode::Fifo);
  let mut spawned = Vec::new();
  state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  state.arrive(0);
  assert!(state.claim(0).is_some());
  state
    .submit(Some(0), Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  assert!(!state.enter_blocking(0, |slot| {
    spawned.push(slot);
    Ok(())
  }));
  assert_eq!(state.effective_limit(), 1);
  assert_eq!(spawned, vec![0]);
  assert!(!state.exit_blocking(0));
}

#[test]
fn exit_blocking_wakes_sleeping_surplus_worker() {
  let mut state = Pool::with_limits(1, 2, 1, TaskPeekingMode::Fifo);
  state.submit(None, Runnable::new(|| {}), |_| Ok(())).unwrap();
  state.arrive(0);
  assert!(state.claim(0).is_some());
  state.submit(Some(0), Runnable::new(|| {}), |_| Ok(())).unwrap();
  assert!(!state.enter_blocking(0, |_| Ok(())));
  state.arrive(1);
  assert!(state.claim(1).is_some());
  state.fall_asleep(1);
  assert!(state.keeps_sleeping());

  // Exiting blocking makes slot 1 surplus and signals sleepers to retire.
  assert!(state.exit_blocking(0));
  assert!(!state.keeps_sleeping());
  state.wake_up();
  assert!(state.is_surplus());
  assert!(!state.retire_surplus(1));
  assert!(!state.is_surplus());
}

#[test]
fn panic_on_surplus_slot_retires_without_spawning_replacement() {
  let mut state = Pool::with_limits(1, 2, 1, TaskPeekingMode::Fifo);
  let mut spawned = Vec::new();
  state
    .submit(None, Runnable::new(|| {}), |slot| {
      spawned.push(slot);
      Ok(())
    })
    .unwrap();
  state.arrive(0);
  assert!(state.claim(0).is_some());
  state.submit(Some(0), Runnable::new(|| {}), |_| Ok(())).unwrap();
  state.enter_blocking(0, |slot| {
    spawned.push(slot);
    Ok(())
  });
  state.arrive(1);
  assert!(state.claim(1).is_some());

  // Slot 0 unwinds out of blocking and then hits replace_after_panic.
  assert!(!state.exit_blocking(0));
  assert!(state.is_surplus());
  assert_eq!(
    state.replace(0, |slot| {
      spawned.push(slot);
      Ok(())
    }),
    (true, false)
  );
  assert_eq!(spawned, vec![0, 1], "surplus panicked slot retired without starting a replacement");
  assert!(!state.is_surplus());
}
