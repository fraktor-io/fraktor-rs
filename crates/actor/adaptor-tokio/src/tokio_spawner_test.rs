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

use core::time::Duration;
use std::thread;

use fraktor_actor_port::TaskSpawner;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::{yield_now, JoinError, JoinHandle};
use tokio::time::timeout;

use super::TokioSpawner;
use crate::tests::dilated;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn runtime() -> Runtime {
  Builder::new_current_thread().enable_time().build().expect("the runtime builds")
}

fn join<T>(runtime: &Runtime, task: JoinHandle<T>) -> Result<T, JoinError> {
  runtime.block_on(async { timeout(dilated(TEST_TIMEOUT), task).await.expect("the task finishes") })
}

#[test]
fn spawn_returns_the_future_result_to_a_caller_outside_the_runtime() {
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());

  let task = spawner.spawn(async {
    yield_now().await;
    42
  });

  assert_eq!(join(&runtime, task).expect("the future succeeds"), 42);
}

#[test]
fn spawn_propagates_a_panicking_future_as_a_join_error() {
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());

  let task = spawner.spawn(async { panic!("async task panic") });

  assert!(join(&runtime, task).expect_err("the future panics").is_panic());
}

#[test]
fn spawn_blocking_returns_the_result_of_work_run_off_the_async_thread() {
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());
  let async_thread = runtime.block_on(async { thread::current().id() });

  let task = spawner
    .spawn_blocking(|| (thread::current().id(), Handle::try_current().is_ok(), TokioSpawner::caller_may_block(), 42));

  let (blocking_thread, has_runtime, may_block, result) = join(&runtime, task).expect("the blocking work succeeds");
  assert_ne!(blocking_thread, async_thread);
  assert!(has_runtime, "blocking work runs with a Tokio runtime handle entered");
  assert_eq!(may_block, Some(true), "a blocking pool thread controlled by TokioSpawner may block");
  assert_eq!(result, 42);
}

#[test]
fn spawn_blocking_propagates_a_panicking_closure_as_a_join_error() {
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());

  let task = spawner.spawn_blocking(|| panic!("blocking task panic"));

  assert!(join(&runtime, task).expect_err("the blocking work panics").is_panic());
}

#[test]
fn a_thread_that_polls_tasks_may_not_block_and_any_other_thread_is_unknown() {
  let asked = TokioSpawner::caller_may_block;
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());

  assert_eq!(asked(), None, "the thread of a test");
  assert_eq!(runtime.block_on(async { asked() }), Some(false), "block_on");
  assert_eq!(join(&runtime, spawner.spawn(async move { asked() })).expect("the task ends"), Some(false));
  assert_eq!(join(&runtime, spawner.spawn_blocking(asked)).expect("the blocking task ends"), Some(true));
  let outside = runtime.block_on(async { thread::spawn(asked).join() });
  assert_eq!(outside.expect("the thread ends"), None, "a thread that a task started");
}

#[test]
fn nested_block_on_inside_spawn_blocking_clears_and_restores_blocking_permission() {
  let runtime = runtime();
  let spawner = TokioSpawner::new(runtime.handle());

  let task = spawner.spawn_blocking(|| {
    let before = TokioSpawner::caller_may_block();

    // A nested current-thread runtime has a distinct Handle::id(), so its
    // block_on automatically reports Some(false) without losing outer state.
    let nested = Builder::new_current_thread().build().expect("nested current-thread runtime builds");
    let inside_nested_rt = nested.block_on(async { TokioSpawner::caller_may_block() });
    let after_nested_rt = TokioSpawner::caller_may_block();

    // Same-runtime Handle::current().block_on wrapped in without_blocking_permission
    // reports Some(false) during polling and restores Some(true) afterwards.
    let inside_same_rt_scope = TokioSpawner::without_blocking_permission(|| {
      Handle::current().block_on(async { TokioSpawner::caller_may_block() })
    });
    let after_same_rt_scope = TokioSpawner::caller_may_block();

    (before, inside_nested_rt, after_nested_rt, inside_same_rt_scope, after_same_rt_scope)
  });

  let (before, inside_nested_rt, after_nested_rt, inside_same_rt_scope, after_same_rt_scope) =
    join(&runtime, task).expect("blocking task finishes");
  assert_eq!(before, Some(true));
  assert_eq!(inside_nested_rt, Some(false));
  assert_eq!(after_nested_rt, Some(true));
  assert_eq!(inside_same_rt_scope, Some(false));
  assert_eq!(after_same_rt_scope, Some(true));
}
