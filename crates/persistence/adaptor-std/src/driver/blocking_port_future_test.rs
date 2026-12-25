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
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use fraktor_persistence_testkit::dilated;

use super::{BlockingPortFuture, IoExecutor, ParallelPool};
use crate::driver::{DriverError, SyncDriver};

#[test]
fn cancellation_does_not_block_joining_stuck_worker_when_future_holds_last_executor() {
  let executor = Arc::new(IoExecutor::try_new("test-cancel-nonblock").expect("spawn executor"));
  let (started_tx, started_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();

  let fut = BlockingPortFuture::new(
    Arc::clone(&executor),
    move || {
      started_tx.send(()).ok();
      release_rx.recv().ok();
      42usize
    },
    |_| 0usize,
  );
  drop(executor);

  let driver = SyncDriver::new();
  let outcome = driver.drive_with_timeout(fut, dilated(Duration::from_millis(20)));
  assert_eq!(outcome, Err(DriverError::TimedOut), "timeout must return without waiting for blocked worker");
  started_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("worker started before cancellation");
  release_tx.send(()).ok();
}

#[test]
fn panicking_job_completes_with_error_and_keeps_worker_alive() {
  let executor = Arc::new(IoExecutor::try_new("test-panic-recovery").expect("spawn executor"));
  let driver = SyncDriver::new();
  let timeout = dilated(Duration::from_secs(2));

  let panicking =
    BlockingPortFuture::new(Arc::clone(&executor), || -> Result<usize, String> { panic!("worker boom") }, Err);
  let first = driver.drive_with_timeout(panicking, timeout).expect("panicking future must complete");
  assert_eq!(first, Err("worker boom".to_owned()));

  let follow_up = BlockingPortFuture::new(Arc::clone(&executor), || Ok::<usize, String>(7), Err);
  let second = driver.drive_with_timeout(follow_up, timeout).expect("follow-up future must complete");
  assert_eq!(second, Ok(7));
}

#[test]
fn idle_parallel_pool_retains_core_worker_and_never_strands_job_on_spawn_failure() {
  let pool = ParallelPool::try_new("test-parallel-core".into(), Duration::from_millis(10)).expect("open pool");
  // Wait well past the idle timeout to verify the core worker does not exit.
  thread::sleep(dilated(Duration::from_millis(40)));
  assert_eq!(
    pool.state.lock().expect("state").live_workers,
    1,
    "parallel pool must retain one core worker after idle timeout"
  );

  // Even when spawning an extra burst worker fails, a submitted job must still run on the core worker.
  let (done_tx, done_rx) = mpsc::channel::<usize>();
  pool.submit_with(
    Box::new(move || {
      done_tx.send(99).ok();
    }),
    |_| Err(io::Error::other("simulated thread spawn failure")),
  );
  assert_eq!(
    done_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("job must not be stranded when spawn fails"),
    99
  );
  pool.close();
}
