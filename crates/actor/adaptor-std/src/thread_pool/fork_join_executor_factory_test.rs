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

use crate::tests::dilated;
use core::num::NonZeroUsize;
use std::collections::BTreeSet;
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::Duration;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutor, DispatcherExecutorFactory, Runnable,
};

use super::ForkJoinExecutorFactory;
use crate::thread_pool::scaled_pool_size;

#[test]
fn default_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ForkJoinExecutorFactory::default_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(8, 1.0, 64));
  assert!((8..=64).contains(&threads));
}

#[test]
fn internal_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ForkJoinExecutorFactory::internal_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(4, 1.0, 64));
  assert!((4..=64).contains(&threads));
}

/// Pekko v2.0.0 `reference.conf` sizes the `default-dispatcher` and the
/// `internal-dispatcher` with `parallelism-factor = 1.0` and
/// `parallelism-max = 64`, and `parallelism-min` of 8 and 4.
fn pekko_fork_join_size(processors: usize, parallelism_min: usize) -> usize {
  processors.max(parallelism_min).min(64)
}

#[test]
fn the_scaled_dispatchers_follow_pekko_reference_conf_for_every_processor_count() {
  for processors in 1..=256 {
    assert_eq!(
      ForkJoinExecutorFactory::default_dispatcher_for(processors).threads().get(),
      pekko_fork_join_size(processors, 8),
      "default-dispatcher with {processors} processors"
    );
    assert_eq!(
      ForkJoinExecutorFactory::internal_dispatcher_for(processors).threads().get(),
      pekko_fork_join_size(processors, 4),
      "internal-dispatcher with {processors} processors"
    );
  }
}

#[test]
fn the_scaled_dispatchers_size_by_the_processors_of_this_machine() {
  let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
  for (name, factory, parallelism_min) in [
    ("default-dispatcher", ForkJoinExecutorFactory::default_dispatcher(), 8),
    ("internal-dispatcher", ForkJoinExecutorFactory::internal_dispatcher(), 4),
  ] {
    assert_eq!(factory.threads().get(), pekko_fork_join_size(processors, parallelism_min), "{name}");
  }
}

fn observe_concurrent_worker_names(executor: &dyn DispatcherExecutor, count: usize) -> BTreeSet<String> {
  let barrier = Arc::new(Barrier::new(count));
  let (tx, rx) = mpsc::channel();
  for _ in 0..count {
    let barrier = Arc::clone(&barrier);
    let tx = tx.clone();
    executor
      .execute(Runnable::new(move || {
        barrier.wait();
        tx.send(thread::current().name().unwrap_or("").to_owned()).unwrap();
      }))
      .unwrap_or_else(|_| panic!("pool takes tasks"));
  }
  (0..count).map(|_| rx.recv_timeout(dilated(Duration::from_secs(5))).unwrap()).collect()
}

fn factory() -> ForkJoinExecutorFactory {
  ForkJoinExecutorFactory::new(NonZeroUsize::new(2).unwrap())
}

/// Tells the two executors apart: a callback submits two tasks while the only
/// thread is busy and an older task waits outside. The fork-join executor runs
/// the callback's own tasks first, the thread pool the oldest task.
fn runs_its_own_submissions_first(executor: Box<dyn DispatcherExecutor>) -> bool {
  let executor: Arc<dyn DispatcherExecutor> = Arc::from(executor);
  let (sent, received) = mpsc::channel();
  let (go, gate) = mpsc::channel::<()>();
  let (inner, nested) = (Arc::clone(&executor), sent.clone());
  let submit = move || {
    gate.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
    inner
      .execute(Runnable::new(move || nested.send("own").unwrap()))
      .unwrap_or_else(|_| panic!("the pool takes tasks"));
  };
  executor.execute(Runnable::new(submit)).unwrap_or_else(|_| panic!("the pool takes tasks"));
  executor
    .execute(Runnable::new(move || sent.send("outside").unwrap()))
    .unwrap_or_else(|_| panic!("the pool takes tasks"));
  go.send(()).unwrap();
  received.recv_timeout(dilated(Duration::from_secs(5))).unwrap() == "own"
}

#[test]
fn create_makes_a_fork_join_executor_of_the_factory_threads() {
  let executor = factory().create("Factory-my.dispatcher");
  let names = observe_concurrent_worker_names(&*executor, 2);
  assert_eq!(names.into_iter().collect::<Vec<_>>(), ["Factory-my.dispatcher-1", "Factory-my.dispatcher-2"]);
  let one = ForkJoinExecutorFactory::new(NonZeroUsize::MIN);
  assert!(runs_its_own_submissions_first(one.create("Factory-one")));
}

#[test]
fn a_pinned_executor_is_a_thread_pool_of_one_thread() {
  let executor = factory().create_pinned("Factory-pinned");
  assert_eq!(observe_concurrent_worker_names(&*executor, 1).into_iter().collect::<Vec<_>>(), ["Factory-pinned-1"]);
  assert!(!runs_its_own_submissions_first(executor));
}

#[test]
fn settings_choose_the_executor_and_its_size() {
  let bounded = ExecutorSettings::empty().with_parallelism_min(1).with_parallelism_max(1);
  for settings in [bounded, bounded.with_executor(ExecutorKind::ForkJoin), bounded.with_executor(ExecutorKind::Default)]
  {
    assert!(runs_its_own_submissions_first(factory().create_with_settings("Factory-fj", &settings)), "{settings:?}");
  }
  let one = FixedPoolSize::Threads(1);
  let pool = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(one);
  assert!(!runs_its_own_submissions_first(factory().create_with_settings("Factory-tp", &pool)));
}

#[test]
fn create_with_settings_scales_and_inherits_the_threads() {
  let three = ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3);
  assert_eq!(observe_concurrent_worker_names(&*factory().create_with_settings("Factory-fj", &three), 3).len(), 3);
  let inherited = factory().create_with_settings("Factory-default", &ExecutorSettings::empty());
  assert_eq!(observe_concurrent_worker_names(&*inherited, 2).len(), 2);
}

#[test]
fn the_keys_of_a_thread_pool_leave_a_fork_join_executor_as_it_is() {
  for size in [0, 1] {
    let settings = ExecutorSettings::empty()
      .with_fixed_pool_size(FixedPoolSize::Threads(size))
      .with_keep_alive_time(Duration::ZERO)
      .with_allow_core_timeout(true);

    let executor = factory().create_with_settings("Factory-default", &settings);

    assert_eq!(observe_concurrent_worker_names(&*executor, 2).len(), 2, "a fixed-pool-size of {size}");
  }
}
