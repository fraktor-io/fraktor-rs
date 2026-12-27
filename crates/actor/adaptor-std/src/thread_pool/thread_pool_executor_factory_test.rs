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

use crate::{affinity_pool::AffinityPoolExecutorFactory, tests::dilated};
use core::num::NonZeroUsize;
use std::collections::BTreeSet;
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutor, DispatcherExecutorFactory, Runnable,
};

use super::{ThreadPoolConfig, ThreadPoolExecutorFactory};

use std::thread;
#[test]
fn each_executor_names_its_threads_after_the_name_it_was_made_with() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create("Factory-my.dispatcher");
  let (names, named) = mpsc::channel();
  executor
    .execute(Runnable::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
    .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  assert_eq!(named.recv_timeout(dilated(Duration::from_secs(5))).unwrap().as_deref(), Some("Factory-my.dispatcher-1"));
}

#[test]
fn a_pinned_executor_has_one_thread_whatever_the_factory_has() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).unwrap());
  let executor = factory.create_pinned("Factory-pinned");
  let (names, named) = mpsc::channel();
  for _ in 0..8 {
    let names = names.clone();
    executor
      .execute(Runnable::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
      .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  }
  for _ in 0..8 {
    assert_eq!(named.recv_timeout(dilated(Duration::from_secs(5))).unwrap().as_deref(), Some("Factory-pinned-1"));
  }
}

#[test]
fn default_blocking_io_dispatcher_uses_fixed_pool_size_16() {
  let factory = ThreadPoolExecutorFactory::default_blocking_io_dispatcher();
  assert_eq!(factory.threads().get(), 16);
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

#[test]
fn create_with_settings_applies_fork_join_parallelism_bounds() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let settings = ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3);
  let executor = factory.create_with_settings("Factory-fj", &settings);
  let names = observe_concurrent_worker_names(&*executor, 3);
  assert_eq!(names.len(), 3, "expected 3 distinct worker threads, got {names:?}");
  executor.shutdown();
}

#[test]
fn create_with_settings_applies_thread_pool_fixed_size() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let two = FixedPoolSize::Threads(2);
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(two);
  let executor = factory.create_with_settings("Factory-tp", &settings);
  let names = observe_concurrent_worker_names(&*executor, 2);
  assert_eq!(names.len(), 2, "expected 2 distinct worker threads, got {names:?}");
  executor.shutdown();
}

/// Returns whether the one thread of `executor` runs what its task submits ahead
/// of an older task from outside, as only a fork-join executor does.
fn has_queues_for_its_threads(executor: Box<dyn DispatcherExecutor>) -> bool {
  let executor: Arc<dyn DispatcherExecutor> = Arc::from(executor);
  let (begin, begins) = mpsc::channel::<()>();
  let (order, ran) = mpsc::channel();
  let (inner, from_inside) = (Arc::clone(&executor), order.clone());
  let submit = move || {
    begins.recv().unwrap();
    inner
      .execute(Runnable::new(move || from_inside.send("inside").unwrap()))
      .unwrap_or_else(|_| panic!("the executor takes tasks"));
  };
  for task in [Runnable::new(submit), Runnable::new(move || order.send("outside").unwrap())] {
    executor.execute(task).unwrap_or_else(|_| panic!("the executor takes tasks"));
  }
  begin.send(()).unwrap();
  let first = ran.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
  ran.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
  first == "inside"
}

/// The name in the section of a dispatcher chooses the executor, whatever the
/// default dispatcher uses (`AbstractDispatcher.scala:410-448`).
#[test]
fn the_name_in_the_settings_chooses_the_executor() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN);
  let affinity = AffinityPoolExecutorFactory::default_affinity_pool();
  let one = ExecutorSettings::empty().with_parallelism_min(1).with_parallelism_max(1);
  let pool =
    ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(1));
  for factory in [&factory as &dyn DispatcherExecutorFactory, &affinity] {
    for executor in [ExecutorKind::Default, ExecutorKind::ForkJoin] {
      let made = factory.create_with_settings("Factory-fj", &one.with_executor(executor));
      assert!(has_queues_for_its_threads(made), "{executor:?} gives a pool without queues of its threads");
    }
  }
  assert!(!has_queues_for_its_threads(factory.create_with_settings("Factory-tp", &pool)));
  assert!(!has_queues_for_its_threads(factory.create_with_settings("Factory-default", &ExecutorSettings::empty())));
}

/// An affinity pool starts its threads when it is made, and a thread pool with its
/// tasks. So a pool of two affinity threads runs the first task on either one, and
/// reports no load.
#[test]
fn settings_that_name_the_affinity_pool_get_one() {
  let two =
    ExecutorSettings::empty().with_executor(ExecutorKind::AffinityPool).with_parallelism_min(2).with_parallelism_max(2);
  let executor = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN).create_with_settings("Factory-affinity", &two);
  assert!(!executor.is_at_full_throttle(), "a thread pool without a thread is at full throttle");
}

/// Pekko reads the section of the executor that the settings name, and of no other
/// one. The configuration of the factory is not part of it.
#[test]
fn another_executor_takes_only_its_own_keys() {
  let factory = ThreadPoolExecutorFactory::with_config(REFUSED);
  for executor in [ExecutorKind::Default, ExecutorKind::ForkJoin] {
    let settings = ExecutorSettings::empty()
      .with_executor(executor)
      .with_parallelism_min(2)
      .with_parallelism_max(2)
      .with_fixed_pool_size(FixedPoolSize::Threads(0))
      .with_keep_alive_time(Duration::ZERO);
    let pool = factory.create_with_settings("Factory-other", &settings);
    assert_eq!(observe_concurrent_worker_names(&*pool, 2).len(), 2, "{executor:?}");
  }
}

/// A configuration that a pool refuses.
const REFUSED: ThreadPoolConfig = ThreadPoolConfig::new(2).with_keep_alive_time(Duration::ZERO);

#[test]
#[should_panic(expected = "a thread pool whose core threads time out needs a keep-alive time above zero")]
fn settings_leave_the_life_of_the_threads_to_the_configuration() {
  let one = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(1));
  ThreadPoolExecutorFactory::with_config(REFUSED).create_with_settings("Factory-refused", &one);
}

#[test]
fn a_pinned_executor_does_not_take_the_configuration() {
  let executor = ThreadPoolExecutorFactory::with_config(REFUSED).create_pinned("Factory-pinned");
  assert_eq!(observe_concurrent_worker_names(&*executor, 1).into_iter().collect::<Vec<_>>(), ["Factory-pinned-1"]);
}

#[test]
fn create_with_empty_settings_inherits_factory_threads() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create_with_settings("Factory-default", &ExecutorSettings::empty());
  let names = observe_concurrent_worker_names(&*executor, 1);
  assert_eq!(names.into_iter().collect::<Vec<_>>(), vec!["Factory-default-1"]);
  executor.shutdown();
}

#[test]
fn threads_reflects_max_pool_size_only_for_bounded_pools() {
  let bounded = ThreadPoolConfig::new(1).with_max_pool_size(4).with_task_queue_size(NonZeroUsize::new(2));
  assert_eq!(ThreadPoolExecutorFactory::with_config(bounded).threads().get(), 4);

  let bounded_clamped = ThreadPoolConfig::new(3).with_max_pool_size(1).with_task_queue_size(NonZeroUsize::new(2));
  assert_eq!(ThreadPoolExecutorFactory::with_config(bounded_clamped).threads().get(), 3);

  let unbounded = ThreadPoolConfig::new(1).with_max_pool_size(4);
  assert_eq!(ThreadPoolExecutorFactory::with_config(unbounded).threads().get(), 1);
}
