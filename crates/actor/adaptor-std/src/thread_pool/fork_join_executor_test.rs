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
  collections::BTreeSet,
  num::NonZeroUsize,
  panic,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{executor::TaskPeekingMode, DispatcherExecutor, Runnable};

use super::{ForkJoinConfig, ForkJoinExecutor, Shared};
use crate::{
  tests::{dilated, handed_back},
  thread_numbers::OwnThreadNumbers,
  thread_pool::blocking,
};

mod fork_join_handover_mbt_test;

const WAIT: Duration = Duration::from_secs(5);

fn pool(threads: usize) -> Arc<ForkJoinExecutor> {
  Arc::new(ForkJoinExecutor::new("pool", NonZeroUsize::new(threads).unwrap()))
}

fn submit(pool: &ForkJoinExecutor, task: impl FnOnce() + Send + 'static) {
  pool.execute(Runnable::new(task)).unwrap_or_else(|_| panic!("the pool takes tasks"));
}

fn next<T>(received: &Receiver<T>) -> T {
  received.recv_timeout(dilated(WAIT)).unwrap()
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

/// Submits a successor `left` times, as an actor that keeps telling itself.
fn keep_busy(pool: &Arc<ForkJoinExecutor>, left: usize, ran: Sender<&'static str>) {
  ran.send("busy").unwrap();
  if left > 0 {
    let next = Arc::clone(pool);
    submit(pool, move || keep_busy(&next, left - 1, ran));
  }
}

#[test]
fn a_worker_claims_three_of_its_own_tasks_before_a_waiting_outside_task() {
  let pool = pool(1);
  let (sent, received) = channel();
  let (go, gate) = channel::<()>();
  let (inner, busy) = (Arc::clone(&pool), sent.clone());
  submit(&pool, move || {
    next(&gate);
    keep_busy(&inner, 8, busy);
  });
  submit(&pool, move || sent.send("outside").unwrap());
  go.send(()).unwrap();

  let ran: Vec<_> = (0..10).map(|_| next(&received)).collect();

  assert_eq!(ran.iter().position(|task| *task == "outside"), Some(4), "{ran:?}");
}

/// Holds a worker with a callback that submits a task for each name it gets.
/// Reports once when it runs, and once for each submission.
fn hold_worker(pool: &Arc<ForkJoinExecutor>, ran: &Sender<&'static str>) -> (Sender<&'static str>, Receiver<()>) {
  let (names, submits) = channel();
  let (done, reports) = channel();
  let (inner, ran) = (Arc::clone(pool), ran.clone());
  submit(pool, move || {
    done.send(()).unwrap();
    for name in submits {
      let ran = ran.clone();
      submit(&inner, move || ran.send(name).unwrap());
      done.send(()).unwrap();
    }
  });
  next(&reports);
  (names, reports)
}

#[test]
fn a_worker_of_three_claims_the_oldest_task_of_two_blocked_workers_and_the_outside() {
  let pool = pool(3);
  let (sent, received) = channel();
  let (one, one_reports) = hold_worker(&pool, &sent);
  let (two, two_reports) = hold_worker(&pool, &sent);
  let (free, _free_reports) = hold_worker(&pool, &sent);

  one.send("first").unwrap();
  next(&one_reports);
  submit(&pool, move || sent.send("second").unwrap());
  two.send("third").unwrap();
  next(&two_reports);
  one.send("fourth").unwrap();
  next(&one_reports);
  drop(free);

  let ran: Vec<_> = (0..4).map(|_| next(&received)).collect();
  assert_eq!(ran, ["first", "second", "third", "fourth"]);
}

#[test]
fn a_callback_that_waits_for_its_own_submission_is_served_by_a_sleeping_worker() {
  let pool = pool(2);
  let (sent, received) = channel();
  let inner = Arc::clone(&pool);
  submit(&pool, move || {
    let (child, ran) = channel();
    submit(&inner, move || child.send(thread_name()).unwrap());
    sent.send((thread_name(), next(&ran))).unwrap();
  });

  let (parent, child) = next(&received);
  assert_ne!(parent, child);
}

/// A worker that gets no signal is left behind, and its task waits for the gate
/// of another. This does not tell whether the workers wake together:
/// `fork_join_state_test.rs` does.
#[test]
fn a_burst_reaches_every_sleeping_worker() {
  let pool = pool(4);
  let (sent, received) = channel();
  for _ in 0..50 {
    let gates: Vec<_> = (0..4)
      .map(|_| {
        let (go, gate) = channel::<()>();
        let sent = sent.clone();
        submit(&pool, move || {
          sent.send(thread_name()).unwrap();
          next(&gate);
        });
        go
      })
      .collect();

    let running: BTreeSet<_> = gates.iter().map(|_| next(&received)).collect();

    assert_eq!(running.len(), 4, "{running:?}");
    gates.iter().for_each(|go| go.send(()).unwrap());
  }
}

#[test]
fn a_worker_of_another_pool_counts_as_outside() {
  let (pool, other) = (pool(1), pool(1));
  let (sent, received) = channel();
  let (go, gate) = channel::<()>();
  submit(&pool, move || next(&gate));
  let (first, second, crossed) = (sent.clone(), sent, Arc::clone(&pool));
  submit(&pool, move || first.send("older").unwrap());
  submit(&other, move || {
    submit(&crossed, move || second.send("younger").unwrap());
    go.send(()).unwrap();
  });

  assert_eq!([next(&received), next(&received)], ["older", "younger"]);
}

struct PayloadThatWaits(Receiver<()>);

impl Drop for PayloadThatWaits {
  fn drop(&mut self) {
    self.0.recv_timeout(dilated(WAIT * 2)).unwrap_or(());
  }
}

#[test]
fn the_replacement_runs_the_panicked_callbacks_tasks_before_the_payload_is_dropped() {
  let pool = pool(1);
  let (release, released) = channel();
  let (sent, received) = channel();
  let inner = Arc::clone(&pool);
  submit(&pool, move || {
    submit(&inner, move || {
      release.send(()).unwrap();
      sent.send(thread_name()).unwrap();
    });
    drop(inner);
    panic::panic_any(PayloadThatWaits(released));
  });

  assert_eq!(next(&received), "pool-2");
}

/// A panic payload whose drop waits inside a managed blocking section.
struct PayloadThatBlocks {
  entered: Sender<()>,
  release: Receiver<()>,
}

impl Drop for PayloadThatBlocks {
  fn drop(&mut self) {
    blocking(|| {
      self.entered.send(()).unwrap_or(());
      self.release.recv_timeout(dilated(WAIT * 2)).unwrap_or(());
    });
  }
}

#[test]
fn a_payload_dropped_after_the_replacement_does_not_block_the_replacements_slot() {
  let pool = pool(1);
  let (entered, enters) = channel();
  let (release, released) = channel();
  submit(&pool, move || panic::panic_any(PayloadThatBlocks { entered, release: released }));
  next(&enters);

  let (sent, _received) = channel();
  let (_replacement, _reports) = hold_worker(&pool, &sent);

  assert_eq!(pool.shared.lock().effective_limit(), 1, "the panicked thread compensates for a slot it handed over");
  assert!(pool.is_at_full_throttle(), "the replacement runs a task");
  release.send(()).unwrap();
}

#[test]
fn a_payload_dropped_after_the_last_task_does_not_block_the_slot_its_worker_left() {
  let pool = pool(1);
  let (entered, enters) = channel();
  let (release, released) = channel();
  let (go, gate) = channel::<()>();
  submit(&pool, move || {
    next(&gate);
    panic::panic_any(PayloadThatBlocks { entered, release: released });
  });
  // Without a waiting task the closed pool keeps the panicked thread, which then finds no task.
  pool.shutdown();
  go.send(()).unwrap();
  next(&enters);

  assert_eq!(pool.shared.lock().effective_limit(), 1, "the ended worker compensates for a slot it left");
  release.send(()).unwrap();
}

#[test]
fn a_refused_task_is_handed_back() {
  let pool = pool(1);
  pool.shutdown();
  let (sent, received) = channel();

  let refused = pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap_err();

  assert!(received.try_recv().is_err(), "the pool ran a task it refused");
  handed_back(refused).into_task().run();
  received.try_recv().expect("the refused task is the one handed in");
}

#[test]
fn every_task_of_concurrent_bursts_runs_once() {
  let pool = pool(4);
  let (sent, received) = channel();
  let producers: Vec<_> = (0..4_u32)
    .map(|producer| {
      let (pool, sent) = (Arc::clone(&pool), sent.clone());
      thread::spawn(move || {
        for i in 0..2_000_u32 {
          let (inner, sent) = (Arc::clone(&pool), sent.clone());
          submit(&pool, move || {
            submit(&inner, move || sent.send(producer * 2_000 + i).unwrap());
          });
        }
      })
    })
    .collect();
  for producer in producers {
    producer.join().unwrap();
  }

  let mut ran: Vec<_> = (0..8_000).map(|_| next(&received)).collect();
  ran.sort_unstable();
  assert_eq!(ran, (0..8_000).collect::<Vec<_>>());
}

#[test]
fn a_replacement_started_after_the_shutdown_runs_what_waits_and_ends() {
  let shared = Arc::new(Shared::new("late", &ForkJoinConfig::new(NonZeroUsize::MIN), OwnThreadNumbers::shared()));
  let (sent, received) = channel();
  let task = Runnable::new(move || sent.send(thread_name()).unwrap());
  shared.lock().go_on(0);
  assert!(shared.queues.push(Some(0), task, &shared.gate).is_ok());

  let mut state = shared.lock();
  state.shut_down();
  shared.settle(state);
  Shared::start_thread(&shared, 0).unwrap();

  assert_eq!(next(&received), "late-1");
  // A thread that ends lets its pool go.
  let deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&shared) > 1 {
    assert!(Instant::now() < deadline, "the replacement does not end");
    thread::yield_now();
  }
  assert_eq!(shared.queues.queue(Some(0)).lock().len(), 0);
}

#[test]
fn a_pool_with_a_free_thread_is_not_at_full_throttle() {
  let pool = pool(2);
  let (sent, _received) = channel();
  assert!(!pool.is_at_full_throttle(), "a new pool has no task");

  let (one, _one_reports) = hold_worker(&pool, &sent);
  let (two, _two_reports) = hold_worker(&pool, &sent);
  assert!(pool.is_at_full_throttle(), "both threads run a task");

  drop(one);
  let deadline = Instant::now() + dilated(WAIT);
  while pool.is_at_full_throttle() {
    assert!(Instant::now() < deadline, "the thread without a task still counts as active");
    thread::yield_now();
  }
  drop(two);
}

/// A worker that looks for a task is on its way to one or to sleep. The pool's
/// lock hides which. The gate is read without that lock, so it must not say more.
#[test]
fn a_worker_that_wakes_only_to_find_nothing_does_not_fill_the_pool() {
  let pool = pool(1);
  let (sent, received) = channel();
  submit(&pool, move || sent.send(()).unwrap());
  next(&received);
  let deadline = Instant::now() + dilated(WAIT);
  let wait_for = |reached: &dyn Fn() -> bool| {
    while !reached() {
      assert!(Instant::now() < deadline, "the worker does not get there");
      thread::yield_now();
    }
  };
  wait_for(&|| pool.shared.gate.view().asleep == 1);

  // The look of the woken worker stops at this queue.
  let queue = pool.shared.queues.queue(None).lock();
  pool.shutdown();
  wait_for(&|| pool.shared.gate.view().looking);

  assert!(!pool.is_at_full_throttle(), "the worker has no task");
  drop(queue);
}

/// The workers 0 and 1 submit a task each, and two more are free. The worker 2,
/// called for the first task, goes through the queues when the second one arrives
/// behind it. Both are equally old, so it takes the second, which it has not
/// counted. The test takes the steps of these three workers itself, so the second
/// task always arrives behind the count. Only the worker 3 has a thread.
#[test]
fn a_task_that_arrives_behind_a_look_does_not_take_the_worker_of_another_one() {
  let shared =
    Arc::new(Shared::new("late", &ForkJoinConfig::new(NonZeroUsize::new(4).unwrap()), OwnThreadNumbers::shared()));
  let (sent, received) = channel();
  let submit = |slot: usize, name: &'static str| {
    let sent = sent.clone();
    let queued = shared.queues.push(Some(slot), Runnable::new(move || sent.send(name).unwrap()), &shared.gate);
    queued.unwrap_or_else(|_| panic!("the pool takes tasks"))
  };
  let mut state = shared.lock();
  for slot in [0, 1, 2] {
    assert!(!state.summon(1, |_| Ok(())).unwrap(), "nobody sleeps");
    if slot < 2 {
      state.arrive(slot);
      state.go_on(slot);
    }
  }
  shared.settle(state);

  let counted = submit(1, "counted");
  assert!(!counted.view.looking);
  let mut state = shared.lock();
  state.arrive(2);
  assert_eq!(shared.look(&state), 1, "the look counts the first task");
  let late = submit(0, "late");
  assert!(late.view.looking, "the second task arrives behind the look");
  shared.queues.claim(2, &shared.gate).expect("a task waits").run();
  assert_eq!(next(&received), "late");
  state.go_on(2);
  shared.settle(state);

  shared.summon(Some(0), &late).unwrap_or_else(|_| panic!("the pool takes tasks"));

  assert_eq!(next(&received), "counted");
}

#[test]
fn new_fork_join_pool_starts_no_thread_and_idle_threads_expire_then_restart() {
  let keep_alive = dilated(Duration::from_millis(20));
  let config = ForkJoinConfig::new(NonZeroUsize::new(2).unwrap()).with_keep_alive_time(keep_alive);
  let pool = ForkJoinExecutor::with_config("lazy", config);

  assert_eq!(Arc::strong_count(&pool.shared), 1, "no thread started before first task");

  let (tx, rx) = channel();
  submit(&pool, move || tx.send(thread_name()).unwrap());
  assert_eq!(next(&rx), "lazy-1");

  let deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&pool.shared) > 1 {
    assert!(Instant::now() < deadline, "idle fork-join thread did not expire after keep-alive");
    thread::yield_now();
  }

  let (tx2, rx2) = channel();
  submit(&pool, move || tx2.send(thread_name()).unwrap());
  assert_eq!(next(&rx2), "lazy-2");
}

#[test]
fn lifo_mode_runs_newest_local_task_first() {
  let config = ForkJoinConfig::new(NonZeroUsize::new(1).unwrap()).with_task_peeking_mode(TaskPeekingMode::Lifo);
  let pool = Arc::new(ForkJoinExecutor::with_config("lifo", config));
  let (tx, rx) = channel();
  let inner = Arc::clone(&pool);
  submit(&pool, move || {
    for id in [1_u32, 2, 3] {
      let tx = tx.clone();
      submit(&inner, move || tx.send(id).unwrap());
    }
  });
  let ran: Vec<_> = (0..3).map(|_| next(&rx)).collect();
  assert_eq!(ran, [3, 2, 1]);
}

#[test]
fn fork_join_config_clamps_max_pool_size_and_preserves_defaults() {
  let two = NonZeroUsize::new(2).unwrap();
  let four = NonZeroUsize::new(4).unwrap();
  let one = NonZeroUsize::new(1).unwrap();
  let default = ForkJoinConfig::new(two);
  assert_eq!(default.parallelism(), two);
  assert_eq!(default.max_pool_size().get(), 0x7fff);
  assert_eq!(default.minimum_runnable(), 1);

  let clamped = default.with_max_pool_size(one);
  assert_eq!(clamped.max_pool_size(), two, "max_pool_size cannot be less than parallelism");

  let custom = default.with_max_pool_size(four).with_minimum_runnable(2);
  assert_eq!(custom.max_pool_size(), four);
  assert_eq!(custom.minimum_runnable(), 2);
}

/// The JDK 25+ cases of `ForkJoinExecutorConfiguratorSpec.scala:81-126, 188-193`.
#[test]
fn the_default_minimum_runnable_follows_pekkos_auto_policy() {
  for (parallelism, expected) in
    [(1, 1), (2, 1), (3, 1), (4, 2), (8, 4), (15, 7), (16, 8), (17, 8), (64, 8), (usize::MAX, 8)]
  {
    let config = ForkJoinConfig::new(NonZeroUsize::new(parallelism).unwrap());
    assert_eq!(config.minimum_runnable(), expected, "parallelism {parallelism}");
    assert_eq!(config.with_minimum_runnable(0).minimum_runnable(), 0);
    assert_eq!(config.with_minimum_runnable(9).minimum_runnable(), 9);
  }
}

#[test]
fn managed_blocking_avoids_deadlock_when_all_base_workers_block_on_pool_tasks() {
  let config = ForkJoinConfig::new(NonZeroUsize::new(2).unwrap())
    .with_max_pool_size(NonZeroUsize::new(4).unwrap())
    .with_minimum_runnable(1);
  let pool = Arc::new(ForkJoinExecutor::with_config("block-avoid", config));
  let (started_tx, started_rx) = channel();
  let (done_tx, done_rx) = channel();
  let (child_tx, child_rx) = channel();

  // Hold both base workers inside blocking sections waiting on tasks submitted to the same pool.
  for id in 0..2_u32 {
    let inner = Arc::clone(&pool);
    let started_tx = started_tx.clone();
    let done_tx = done_tx.clone();
    let child_tx = child_tx.clone();
    submit(&pool, move || {
      let (reply_tx, reply_rx) = channel();
      let parent_thread = thread_name();
      submit(&inner, move || {
        let helper_thread = thread_name();
        child_tx.send((id, helper_thread.clone())).unwrap();
        reply_tx.send(helper_thread).unwrap();
      });
      started_tx.send(id).unwrap();
      let helper_thread = blocking(|| next(&reply_rx));
      assert_ne!(parent_thread, helper_thread, "compensating thread served the child task");
      done_tx.send(id).unwrap();
    });
  }

  let mut started: Vec<_> = (0..2).map(|_| next(&started_rx)).collect();
  started.sort_unstable();
  assert_eq!(started, [0, 1]);

  let mut completed: Vec<_> = (0..2).map(|_| next(&done_rx)).collect();
  completed.sort_unstable();
  assert_eq!(completed, [0, 1]);
  let mut served: Vec<_> = (0..2).map(|_| next(&child_rx).0).collect();
  served.sort_unstable();
  assert_eq!(served, [0, 1]);
}

#[test]
fn managed_blocking_compensates_tasks_submitted_after_worker_enters_blocking() {
  let config = ForkJoinConfig::new(NonZeroUsize::new(1).unwrap())
    .with_max_pool_size(NonZeroUsize::new(2).unwrap())
    .with_minimum_runnable(1);
  let pool = Arc::new(ForkJoinExecutor::with_config("block-first", config));
  let (entered_tx, entered_rx) = channel();
  let (unblock_tx, unblock_rx) = channel();
  let (done_tx, done_rx) = channel();

  submit(&pool, move || {
    let value = blocking(|| {
      entered_tx.send(thread_name()).unwrap();
      next(&unblock_rx)
    });
    done_tx.send(value).unwrap();
  });

  let blocked_thread = next(&entered_rx);
  let (helper_tx, helper_rx) = channel();
  submit(&pool, move || {
    helper_tx.send(thread_name()).unwrap();
    unblock_tx.send(42_u32).unwrap();
  });

  let helper_thread = next(&helper_rx);
  assert_ne!(blocked_thread, helper_thread);
  assert_eq!(next(&done_rx), 42);
}

#[test]
fn compensating_worker_count_is_bounded_by_max_pool_size() {
  let config = ForkJoinConfig::new(NonZeroUsize::new(1).unwrap())
    .with_max_pool_size(NonZeroUsize::new(3).unwrap())
    .with_minimum_runnable(1);
  let pool = Arc::new(ForkJoinExecutor::with_config("bounded-comp", config));
  let (entered_tx, entered_rx) = channel();
  let (release_tx, release_rx) = channel();
  let release_rx = Arc::new(Mutex::new(release_rx));

  // Submit 5 blocking tasks; only 3 total threads (1 base + 2 compensating) may run concurrently.
  for id in 0..5_u32 {
    let entered_tx = entered_tx.clone();
    let release_rx = Arc::clone(&release_rx);
    submit(&pool, move || {
      blocking(|| {
        entered_tx.send((id, thread_name())).unwrap();
        let rx = release_rx.lock().unwrap();
        rx.recv_timeout(dilated(WAIT)).unwrap();
      });
    });
  }

  let mut active = BTreeSet::new();
  for _ in 0..3 {
    let (_, name) = next(&entered_rx);
    active.insert(name);
  }
  assert_eq!(active.len(), 3, "pool grew to max_pool_size = 3");
  assert!(
    entered_rx.recv_timeout(dilated(Duration::from_millis(40))).is_err(),
    "fourth task must wait while max_pool_size = 3 threads are all blocked"
  );

  for _ in 0..5 {
    release_tx.send(()).unwrap();
  }
  for _ in 0..2 {
    next(&entered_rx);
  }
}

#[test]
fn panic_inside_blocking_restores_state_and_nested_blocking_works() {
  let config = ForkJoinConfig::new(NonZeroUsize::new(1).unwrap())
    .with_max_pool_size(NonZeroUsize::new(2).unwrap())
    .with_minimum_runnable(1);
  let pool = Arc::new(ForkJoinExecutor::with_config("panic-block", config));

  // Nested blocking returns inner value cleanly.
  let (nested_tx, nested_rx) = channel();
  submit(&pool, move || {
    let out = blocking(|| blocking(|| 7_u32 * 6));
    nested_tx.send(out).unwrap();
  });
  assert_eq!(next(&nested_rx), 42);

  // Panic inside nested blocking unwinds both guards and keeps the pool healthy.
  let (entered_tx, entered_rx) = channel();
  let (unblock_tx, unblock_rx) = channel();
  let inner = Arc::clone(&pool);
  submit(&pool, move || {
    let (helper_tx, helper_rx) = channel();
    submit(&inner, move || {
      helper_tx.send(()).unwrap();
      next(&unblock_rx);
    });
    blocking(|| {
      entered_tx.send(()).unwrap();
      next(&helper_rx);
      blocking(|| panic::panic_any("intentional panic inside blocking"));
    });
  });

  next(&entered_rx);
  unblock_tx.send(()).unwrap();

  // After the panic and helper completion, surplus worker retires and target parallelism is restored.
  let deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&pool.shared) > 2 {
    assert!(Instant::now() < deadline, "surplus thread did not retire after panic unwind");
    thread::yield_now();
  }

  let (after_tx, after_rx) = channel();
  submit(&pool, move || after_tx.send(99_u32).unwrap());
  assert_eq!(next(&after_rx), 99);
}

#[test]
fn blocking_outside_fork_join_worker_runs_directly() {
  let value = blocking(|| 123_u32);
  assert_eq!(value, 123);

  let caught = panic::catch_unwind(|| blocking(|| panic::panic_any("off-pool panic")));
  assert!(caught.is_err());
}

#[test]
fn compensating_threads_retire_on_exit_idle_and_shutdown() {
  let keep_alive = dilated(Duration::from_millis(30));
  let config = ForkJoinConfig::new(NonZeroUsize::new(1).unwrap())
    .with_max_pool_size(NonZeroUsize::new(2).unwrap())
    .with_minimum_runnable(1)
    .with_keep_alive_time(keep_alive);
  let pool = Arc::new(ForkJoinExecutor::with_config("retire-comp", config));
  let (entered_tx, entered_rx) = channel();
  let (release_tx, release_rx) = channel();
  let (helper_done_tx, helper_done_rx) = channel();
  let inner = Arc::clone(&pool);

  submit(&pool, move || {
    submit(&inner, move || {
      helper_done_tx.send(thread_name()).unwrap();
    });
    blocking(|| {
      entered_tx.send(()).unwrap();
      next(&release_rx);
    });
  });

  next(&entered_rx);
  next(&helper_done_rx);
  release_tx.send(()).unwrap();

  // Both workers expire cleanly once idle past keep-alive.
  let deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&pool.shared) > 1 {
    assert!(Instant::now() < deadline, "workers did not retire on idle");
    thread::yield_now();
  }

  // Shutdown while blocked with a queued task still drains and terminates all threads.
  let (b_tx, b_rx) = channel();
  let (c_tx, c_rx) = channel();
  let (done_tx, done_rx) = channel();
  let inner = Arc::clone(&pool);
  submit(&pool, move || {
    let (r_tx, r_rx) = channel();
    submit(&inner, move || {
      c_tx.send(()).unwrap();
      r_tx.send(7_u32).unwrap();
    });
    b_tx.send(()).unwrap();
    let v = blocking(|| next(&r_rx));
    done_tx.send(v).unwrap();
  });
  next(&b_rx);
  pool.shutdown();
  next(&c_rx);
  assert_eq!(next(&done_rx), 7);

  let shutdown_deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&pool.shared) > 1 {
    assert!(Instant::now() < shutdown_deadline, "workers did not exit after shutdown");
    thread::yield_now();
  }
}
