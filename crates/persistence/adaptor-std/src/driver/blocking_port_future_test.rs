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
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_testkit::{
  dilated,
  tck::{drive_port_future, file_dispatcher},
};

use super::{BlockingPortFuture, DROPPED_BY_DISPATCHER};
use crate::driver::SerializedFileWork;

#[test]
fn cancellation_does_not_wait_for_a_stuck_task() {
  // Dropped last, after the task is released: its system must not end inside `poll` with the task stuck.
  let dispatcher = file_dispatcher();
  let (started_tx, started_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();

  let fut = BlockingPortFuture::new(
    Arc::clone(&dispatcher),
    move || {
      started_tx.send(()).ok();
      release_rx.recv().ok();
      42usize
    },
    |_| 0usize,
  );

  let outcome = drive_port_future(fut, dilated(Duration::from_millis(20)));
  assert_eq!(outcome, None, "timeout must return without waiting for the blocked task");
  started_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("task started before cancellation");
  release_tx.send(()).ok();
}

#[test]
fn panicking_task_completes_with_error_and_keeps_the_line_going() {
  let executor: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(file_dispatcher()));
  let timeout = dilated(Duration::from_secs(2));

  let panicking =
    BlockingPortFuture::new(Arc::clone(&executor), || -> Result<usize, String> { panic!("worker boom") }, Err);
  let first = drive_port_future(panicking, timeout).expect("panicking future must complete");
  assert_eq!(first, Err("worker boom".to_owned()));

  let follow_up = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
  let second = drive_port_future(follow_up, timeout).expect("follow-up future must complete");
  assert_eq!(second, Ok(7));
}

/// Refuses its tasks as a dispatcher of an actor system does: it drops them, then panics.
struct Refusing;

impl TaskExecutor for Refusing {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    drop(task);
    panic!("the task was rejected twice");
  }
}

#[test]
fn a_task_that_the_dispatcher_drops_fails_its_future() {
  let refusing: Arc<dyn TaskExecutor> = Arc::new(Refusing);
  let in_line: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(Arc::clone(&refusing)));
  for executor in [refusing, Arc::clone(&in_line), in_line] {
    let refused = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
    let outcome = drive_port_future(refused, dilated(Duration::from_secs(2)));
    assert_eq!(outcome, Some(Err(DROPPED_BY_DISPATCHER.to_owned())));
  }
}
