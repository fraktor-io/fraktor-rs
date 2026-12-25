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
    atomic::AtomicU64,
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{executor::TaskPeekingMode, DispatcherExecutor, Runnable};

use super::{ForkJoinConfig, ForkJoinExecutor, ForkJoinState, Shared};
use crate::tests::dilated;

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

#[test]
fn a_refused_task_is_handed_back() {
  let pool = pool(1);
  pool.shutdown();
  let (sent, received) = channel();

  let refused = pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap_err();

  assert!(received.try_recv().is_err(), "the pool ran a task it refused");
  refused.into_task().run();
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
  producers.into_iter().for_each(|producer| producer.join().unwrap());

  let mut ran: Vec<_> = (0..8_000).map(|_| next(&received)).collect();
  ran.sort_unstable();
  assert_eq!(ran, (0..8_000).collect::<Vec<_>>());
}

#[test]
fn a_replacement_started_after_the_shutdown_runs_what_waits_and_ends() {
  let shared = Arc::new(Shared {
    id: u64::MAX,
    name: "late".to_owned(),
    keep_alive_time: Duration::from_secs(60),
    state: Mutex::new(ForkJoinState::with_peeking_mode(1, TaskPeekingMode::Fifo)),
    available: Condvar::new(),
    started: AtomicU64::new(0),
  });
  let (sent, received) = channel();
  shared.lock().submit(Some(0), Runnable::new(move || sent.send(thread_name()).unwrap()), |_| Ok(())).unwrap();

  assert!(shared.lock().needs_workers());
  shared.lock().shut_down();
  Shared::start_thread(&shared, 0).unwrap();

  assert_eq!(next(&received), "late-1");
  // A thread that ends lets its pool go.
  let deadline = Instant::now() + dilated(WAIT);
  while Arc::strong_count(&shared) > 1 {
    assert!(Instant::now() < deadline, "the replacement does not end");
    thread::yield_now();
  }
  assert!(!shared.lock().needs_workers());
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
