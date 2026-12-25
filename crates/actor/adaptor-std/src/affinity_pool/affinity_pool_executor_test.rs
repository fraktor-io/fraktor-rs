// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  env,
  hint::black_box,
  num::NonZeroUsize,
  panic,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Barrier,
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};

use super::{AffinityPoolConfig, AffinityPoolExecutor, FairDistributionHashCache, QueueSelector, RejectionHandler};
use crate::{affinity_pool::AffinityPoolExecutorFactory, thread_pool::ForkJoinExecutorFactory};

fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.parse::<f64>().ok())
    .filter(|&value| value.is_finite() && value > 0.0)
    .unwrap_or(1.0);
  base.mul_f64(factor)
}

struct FixedQueueSelector(usize);

impl QueueSelector for FixedQueueSelector {
  fn select_queue(&self, _task: &Runnable, queues: usize) -> usize {
    self.0 % queues
  }
}

#[test]
fn config_defaults_match_pekko_reference_conf() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(4).unwrap());
  assert_eq!(config.parallelism().get(), 4);
  assert_eq!(config.task_queue_size().get(), 512);
  assert_eq!(config.idle_cpu_level(), 5);
  assert_eq!(config.fair_work_distribution_threshold(), 128);
}

#[test]
fn config_applies_executor_settings() {
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::AffinityPool)
    .with_parallelism_min(2)
    .with_parallelism_factor(1.0)
    .with_parallelism_max(2)
    .with_task_queue_size(16)
    .with_idle_cpu_level(8)
    .with_fair_work_distribution_threshold(64);
  let config = AffinityPoolConfig::new(NonZeroUsize::new(4).unwrap()).with_settings(&settings);
  assert_eq!(config.parallelism().get(), 2);
  assert_eq!(config.task_queue_size().get(), 16);
  assert_eq!(config.idle_cpu_level(), 8);
  assert_eq!(config.fair_work_distribution_threshold(), 64);
}

#[test]
#[should_panic(expected = "idle-cpu-level must be between 1 and 10")]
fn config_rejects_idle_cpu_level_out_of_range() {
  let _ = AffinityPoolConfig::new(NonZeroUsize::MIN).with_idle_cpu_level(0);
}

#[test]
#[should_panic(expected = "fair-work-distribution.threshold must be between 0 and 2048")]
fn config_rejects_threshold_above_max() {
  let _ = AffinityPoolConfig::new(NonZeroUsize::MIN).with_fair_work_distribution_threshold(2049);
}

#[test]
fn executes_tasks_with_thread_names_and_graceful_shutdown() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(2).unwrap());
  let pool = AffinityPoolExecutor::new("sys-affinity", config);
  let (tx, rx) = mpsc::channel();
  for i in 0..8 {
    let tx = tx.clone();
    pool
      .execute(Runnable::new(move || {
        let name = thread::current().name().unwrap_or("").to_owned();
        tx.send((i, name)).unwrap();
      }))
      .unwrap();
  }
  drop(tx);
  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_shutdown());
  assert!(pool.is_terminated());

  let results: Vec<_> = rx.into_iter().collect();
  assert_eq!(results.len(), 8);
  for (_, name) in results {
    assert!(name.starts_with("sys-affinity-"), "unexpected thread name: {name}");
  }
}

#[test]
fn rejects_tasks_when_bounded_queue_overflows() {
  let config =
    AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap()).with_task_queue_size(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::with_queue_selector("sys-overflow", config, Arc::new(FixedQueueSelector(0)));

  let started = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let s = Arc::clone(&started);
  let r = Arc::clone(&release);
  pool
    .execute(Runnable::new(move || {
      s.wait();
      r.wait();
    }))
    .unwrap();
  started.wait();

  // Queue capacity is 1: first queued task succeeds, second overflows and is rejected.
  let ran = Arc::new(AtomicUsize::new(0));
  let ran_clone = Arc::clone(&ran);
  pool
    .execute(Runnable::new(move || {
      ran_clone.fetch_add(1, Ordering::SeqCst);
    }))
    .unwrap();

  let overflow = pool.execute(Runnable::new(|| {}));
  assert!(overflow.is_err(), "expected overflow rejection when per-worker queue is full");
  drop(overflow);

  release.wait();
  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert_eq!(ran.load(Ordering::SeqCst), 1);
}

#[test]
fn rejects_tasks_after_shutdown() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::new("sys-reject-shutdown", config);
  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  let rejected = pool.execute(Runnable::new(|| {}));
  assert!(rejected.is_err(), "expected rejection after shutdown");
}

#[test]
fn replaces_panicking_worker_and_continues_draining_queue() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::with_queue_selector("sys-panic", config, Arc::new(FixedQueueSelector(0)));

  let (tx, rx) = mpsc::channel();
  let tx_first = tx.clone();
  pool
    .execute(Runnable::new(move || {
      tx_first.send(thread::current().name().unwrap_or("").to_owned()).unwrap();
      panic!("intentional worker panic");
    }))
    .unwrap();

  let first_thread = rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
  pool
    .execute(Runnable::new(move || {
      tx.send(thread::current().name().unwrap_or("").to_owned()).unwrap();
    }))
    .unwrap();

  let second_thread = rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
  assert_ne!(first_thread, second_thread, "panicked worker must be replaced by a new thread");
  assert!(second_thread.starts_with("sys-panic-"));

  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
}

#[test]
fn fair_distribution_hash_cache_is_deterministic_and_respects_threshold() {
  let selector = FairDistributionHashCache::new(2);
  let t1 = Runnable::new(|| {}).with_affinity_key(1);
  let t2 = Runnable::new(|| {}).with_affinity_key(2);
  let t3 = Runnable::new(|| {}).with_affinity_key(3);
  let t4 = Runnable::new(|| {}).with_affinity_key(4);

  // Pekko `AffinityPool.scala:451`: `prev.size > threshold`, so with
  // `threshold = 2`, entries at len 0, 1, 2 are cached round-robin (0, 1, 2)
  // and the 4th (len 3 > 2) falls back to `sbhash(4) = 0x1ddc_3118`, `% 4 == 0`
  // (distinct from the next cached round-robin queue `3`).
  let q1a = selector.select_queue(&t1, 4);
  let q1b = selector.select_queue(&t1, 4);
  assert_eq!(q1a, q1b);
  assert_eq!(q1a, 0);

  assert_eq!(selector.select_queue(&t2, 4), 1);
  assert_eq!(selector.select_queue(&t3, 4), 2);

  let q4a = selector.select_queue(&t4, 4);
  let q4b = selector.select_queue(&t4, 4);
  assert_eq!(q4a, q4b);
  assert_eq!(q4a, 0, "4th key must bypass round-robin queue 3 and use sbhash(4) % 4 == 0");

  // With `threshold == 0`, caching is disabled and `t1` uses
  // `sbhash(1) = 0x103a_bf86`, `% 4 == 2` (distinct from cached queue `0`).
  let zero = FairDistributionHashCache::new(0);
  let z1 = zero.select_queue(&t1, 4);
  let z2 = zero.select_queue(&t1, 4);
  assert_eq!(z1, z2);
  assert_eq!(z1, 2, "zero threshold must bypass cache queue 0 and use sbhash(1) % 4 == 2");
}

#[test]
fn factory_and_fork_join_factory_wire_affinity_pool_executor() {
  let affinity_factory = AffinityPoolExecutorFactory::default_affinity_pool();
  let pool = affinity_factory.create("sys-affinity-factory");
  let (tx, rx) = mpsc::channel();
  pool
    .execute(Runnable::new(move || {
      tx.send(42_u32).unwrap();
    }))
    .unwrap();
  assert_eq!(rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap(), 42);
  pool.shutdown();

  let fj_factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).unwrap());
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::AffinityPool)
    .with_parallelism_min(2)
    .with_parallelism_factor(1.0)
    .with_parallelism_max(2)
    .with_task_queue_size(8);
  let pool_via_fj = fj_factory.create_with_settings("sys-fj-to-affinity", &settings);
  let (tx2, rx2) = mpsc::channel();
  pool_via_fj
    .execute(Runnable::new(move || {
      tx2.send(99_u32).unwrap();
    }))
    .unwrap();
  assert_eq!(rx2.recv_timeout(dilated(Duration::from_secs(5))).unwrap(), 99);
  pool_via_fj.shutdown();
}

#[test]
fn shutdown_now_after_termination_stays_terminated() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::new("sys-term-monotonic", config);
  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_terminated());

  pool.shutdown_now();
  assert!(pool.is_terminated(), "shutdown_now must not regress Terminated state");
}

#[test]
fn await_termination_handles_duration_max_without_panicking() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::new("sys-duration-max", config);
  pool.shutdown();
  assert!(pool.await_termination(Duration::MAX));
  assert!(pool.is_terminated());
}

#[test]
fn fair_distribution_hash_cache_distinguishes_zst_closures_by_vtable() {
  let selector = FairDistributionHashCache::new(4);
  let t1 = Runnable::new(|| {});
  let t2 = Runnable::new(|| {});
  let q1 = selector.select_queue(&t1, 4);
  let q2 = selector.select_queue(&t2, 4);
  assert_eq!(q1, 0);
  assert_eq!(q2, 1, "distinct ZST closures have distinct vtables and must not collide in the cache");
}

#[test]
fn is_at_full_throttle_returns_false_matching_pekko() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::new("sys-load-metrics", config);
  assert!(!pool.is_at_full_throttle(), "Pekko AffinityPool does not implement LoadMetrics");
  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
}

#[test]
fn panic_during_shutdown_does_not_spawn_replacement_worker() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool = AffinityPoolExecutor::with_queue_selector("sys-panic-shutdown", config, Arc::new(FixedQueueSelector(0)));

  let started = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let s = Arc::clone(&started);
  let r = Arc::clone(&release);
  pool
    .execute(Runnable::new(move || {
      s.wait();
      r.wait();
      panic!("panic while ShuttingDown");
    }))
    .unwrap();
  started.wait();

  pool.shutdown();
  release.wait();
  // Pekko `AffinityPool.scala:194`: `!abruptTermination` prevents abrupt exit
  // of the last worker during `ShuttingDown` from transitioning to `Terminated`
  // until `shutdown_now()` is called.
  assert!(
    !pool.await_termination(dilated(Duration::from_millis(50))),
    "abrupt exit of last worker during ShuttingDown must stay in ShuttingDown until shutdown_now"
  );
  assert!(!pool.is_terminated());

  pool.shutdown_now();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_terminated());
}

struct CountingRejectionHandler(Arc<AtomicUsize>);

impl RejectionHandler for CountingRejectionHandler {
  fn reject(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Err(RejectedExecution::new(task))
  }
}

struct CountingQueueSelector {
  calls: Arc<AtomicUsize>,
  slot: usize,
}

impl QueueSelector for CountingQueueSelector {
  fn select_queue(&self, _task: &Runnable, queues: usize) -> usize {
    self.calls.fetch_add(1, Ordering::SeqCst);
    self.slot % queues
  }
}

#[test]
fn factory_wires_custom_queue_selector_and_rejection_handler() {
  let selector_calls = Arc::new(AtomicUsize::new(0));
  let selector_calls_clone = Arc::clone(&selector_calls);
  let rejections = Arc::new(AtomicUsize::new(0));
  let rejections_clone = Arc::clone(&rejections);
  let config = AffinityPoolConfig::new(NonZeroUsize::new(2).unwrap());
  let factory = AffinityPoolExecutorFactory::new(config)
    .with_queue_selector_factory(move || {
      Arc::new(CountingQueueSelector { calls: Arc::clone(&selector_calls_clone), slot: 1 })
    })
    .with_rejection_handler_factory(move || Arc::new(CountingRejectionHandler(Arc::clone(&rejections_clone))));

  let pool = factory.create("sys-custom-handlers");
  let (tx, rx) = mpsc::channel();
  pool
    .execute(Runnable::new(move || {
      let _ = tx.send(thread::current().name().unwrap_or("").to_owned());
    }))
    .unwrap();
  let worker_name = rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
  assert!(worker_name.starts_with("sys-custom-handlers-"));
  assert_eq!(selector_calls.load(Ordering::SeqCst), 1, "custom QueueSelector must be invoked on execute");

  pool.shutdown();
  let result = pool.execute(Runnable::new(|| {}));
  assert!(result.is_err());
  assert_eq!(selector_calls.load(Ordering::SeqCst), 2);
  assert_eq!(rejections.load(Ordering::SeqCst), 1);
}

#[test]
fn panic_after_shutdown_now_reaches_terminated() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool =
    AffinityPoolExecutor::with_queue_selector("sys-panic-shutdown-now", config, Arc::new(FixedQueueSelector(0)));

  let started = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let s = Arc::clone(&started);
  let r = Arc::clone(&release);
  pool
    .execute(Runnable::new(move || {
      s.wait();
      r.wait();
      panic!("panic after shutdown_now");
    }))
    .unwrap();
  started.wait();

  pool.shutdown_now();
  assert!(!pool.is_terminated(), "worker is still running");
  release.wait();
  assert!(
    pool.await_termination(dilated(Duration::from_secs(5))),
    "pool must reach Terminated when last worker panics after shutdown_now"
  );
  assert!(pool.is_terminated());
}

#[test]
fn config_with_settings_preserves_base_parallelism_when_unset() {
  let base = AffinityPoolConfig::new(NonZeroUsize::MIN);
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::AffinityPool).with_idle_cpu_level(8);
  let updated = base.with_settings(&settings);
  assert_eq!(updated.parallelism(), NonZeroUsize::MIN, "base parallelism must be preserved when unset");
  assert_eq!(updated.idle_cpu_level(), 8);
}

#[test]
#[should_panic(expected = "affinity-pool-executor.task-queue-size must be positive")]
fn config_with_settings_rejects_non_positive_task_queue_size() {
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::AffinityPool).with_task_queue_size(0);
  let _ = AffinityPoolConfig::new(NonZeroUsize::MIN).with_settings(&settings);
}

#[test]
fn fair_distribution_hash_cache_uses_stable_affinity_key_across_distinct_runnables() {
  let selector = FairDistributionHashCache::new(4);
  let r1 = Runnable::new(move || {
    black_box(1_u64);
  })
  .with_affinity_key(0xCAFE);
  let r2 = Runnable::new(move || {
    black_box(2_u64);
  })
  .with_affinity_key(0xCAFE);
  let r3 = Runnable::new(move || {
    black_box(3_u64);
  })
  .with_affinity_key(0xBEEF);

  assert_eq!(selector.select_queue(&r1, 4), 0);
  assert_eq!(selector.select_queue(&r2, 4), 0, "same affinity key must map to same queue across distinct Runnables");
  assert_eq!(selector.select_queue(&r3, 4), 1);
}

struct DropSignal(mpsc::Sender<()>);

impl Drop for DropSignal {
  fn drop(&mut self) {
    let _ = self.0.send(());
  }
}

struct PanickingDropSignal(mpsc::Sender<()>);

impl Drop for PanickingDropSignal {
  fn drop(&mut self) {
    let _ = self.0.send(());
    panic!("intentional panic inside Drop");
  }
}

#[test]
fn panic_during_shutdown_drops_queued_tasks_for_exited_worker() {
  let config =
    AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap()).with_task_queue_size(NonZeroUsize::new(2).unwrap());
  let pool =
    AffinityPoolExecutor::with_queue_selector("sys-panic-drop-queued", config, Arc::new(FixedQueueSelector(0)));

  let started = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let s = Arc::clone(&started);
  let r = Arc::clone(&release);
  pool
    .execute(Runnable::new(move || {
      s.wait();
      r.wait();
      panic!("abrupt exit while ShuttingDown");
    }))
    .unwrap();
  started.wait();

  let (drop_tx, drop_rx) = mpsc::channel();
  let guard = DropSignal(drop_tx);
  pool
    .execute(Runnable::new(move || {
      let _keep = guard;
    }))
    .unwrap();

  pool.shutdown();
  release.wait();

  drop_rx
    .recv_timeout(dilated(Duration::from_secs(5)))
    .expect("queued task must be dropped once its worker exits abruptly during ShuttingDown");
  assert!(!pool.is_terminated(), "abrupt exit during ShuttingDown must stay non-terminated until shutdown_now");

  pool.shutdown_now();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_terminated());
}

#[test]
fn shutdown_now_drops_queued_tasks_even_when_drop_panics() {
  let config =
    AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap()).with_task_queue_size(NonZeroUsize::new(2).unwrap());
  let pool =
    AffinityPoolExecutor::with_queue_selector("sys-shutdown-now-drop", config, Arc::new(FixedQueueSelector(0)));

  let started = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let s = Arc::clone(&started);
  let r = Arc::clone(&release);
  pool
    .execute(Runnable::new(move || {
      s.wait();
      r.wait();
    }))
    .unwrap();
  started.wait();

  let (drop1_tx, drop1_rx) = mpsc::channel();
  let guard1 = PanickingDropSignal(drop1_tx);
  pool
    .execute(Runnable::new(move || {
      let _keep = guard1;
    }))
    .unwrap();

  let (drop2_tx, drop2_rx) = mpsc::channel();
  let guard2 = DropSignal(drop2_tx);
  pool
    .execute(Runnable::new(move || {
      let _keep = guard2;
    }))
    .unwrap();

  pool.shutdown_now();
  release.wait();

  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_terminated());
  drop1_rx.recv_timeout(dilated(Duration::from_secs(1))).expect("first queued task must be dropped");
  drop2_rx
    .recv_timeout(dilated(Duration::from_secs(1)))
    .expect("second queued task must still be dropped after first task's Drop panicked");
}

#[test]
fn panicking_drop_of_panic_payload_is_contained() {
  let config = AffinityPoolConfig::new(NonZeroUsize::new(1).unwrap());
  let pool =
    AffinityPoolExecutor::with_queue_selector("sys-double-panic-payload", config, Arc::new(FixedQueueSelector(0)));

  let (drop_tx, drop_rx) = mpsc::channel();
  pool
    .execute(Runnable::new(move || {
      panic::panic_any(PanickingDropSignal(drop_tx));
    }))
    .unwrap();
  drop_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("panic payload must be dropped");

  let (tx, rx) = mpsc::channel();
  pool
    .execute(Runnable::new(move || {
      tx.send(7_u32).unwrap();
    }))
    .unwrap();
  assert_eq!(rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap(), 7);

  pool.shutdown();
  assert!(pool.await_termination(dilated(Duration::from_secs(5))));
  assert!(pool.is_terminated());
}
