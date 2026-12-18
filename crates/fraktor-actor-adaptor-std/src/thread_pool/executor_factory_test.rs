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
use std::time::Duration;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::ThreadPoolExecutorFactory;
use crate::thread_pool::scaled_pool_size;

use std::thread;
#[test]
fn each_executor_names_its_threads_after_the_name_it_was_made_with() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create("Factory-my.dispatcher");
  let (names, named) = mpsc::channel();
  executor
    .execute(Box::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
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
      .execute(Box::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
      .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  }
  for _ in 0..8 {
    assert_eq!(named.recv_timeout(dilated(Duration::from_secs(5))).unwrap().as_deref(), Some("Factory-pinned-1"));
  }
}

#[test]
fn default_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ThreadPoolExecutorFactory::default_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(8, 1.0, 64));
  assert!((8..=64).contains(&threads));
}

#[test]
fn internal_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ThreadPoolExecutorFactory::internal_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(4, 1.0, 64));
  assert!((4..=64).contains(&threads));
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
      .execute(Box::new(move || {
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
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(2);
  let executor = factory.create_with_settings("Factory-tp", &settings);
  let names = observe_concurrent_worker_names(&*executor, 2);
  assert_eq!(names.len(), 2, "expected 2 distinct worker threads, got {names:?}");
  executor.shutdown();
}

#[test]
fn create_with_empty_settings_inherits_factory_threads() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create_with_settings("Factory-default", &ExecutorSettings::empty());
  let names = observe_concurrent_worker_names(&*executor, 1);
  assert_eq!(names.into_iter().collect::<Vec<_>>(), vec!["Factory-default-1"]);
  executor.shutdown();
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
      ThreadPoolExecutorFactory::default_dispatcher_for(processors).threads().get(),
      pekko_fork_join_size(processors, 8),
      "default-dispatcher with {processors} processors"
    );
    assert_eq!(
      ThreadPoolExecutorFactory::internal_dispatcher_for(processors).threads().get(),
      pekko_fork_join_size(processors, 4),
      "internal-dispatcher with {processors} processors"
    );
  }
}

#[test]
fn the_scaled_dispatchers_size_by_the_processors_of_this_machine() {
  let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
  for (name, factory, parallelism_min) in [
    ("default-dispatcher", ThreadPoolExecutorFactory::default_dispatcher(), 8),
    ("internal-dispatcher", ThreadPoolExecutorFactory::internal_dispatcher(), 4),
  ] {
    assert_eq!(factory.threads().get(), pekko_fork_join_size(processors, parallelism_min), "{name}");
  }
}
