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

//! Unit tests for the real-time timer of an ask's deadline.

use crate::tests::dilated;
use core::time::Duration;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  mpsc, Arc,
};

use fraktor_actor_port::{DeadlineJob, DeadlineTimer};

use super::{lock, schedule_cancellable, DeliveryPool};
use crate::StdExecutionHost;

use std::thread;
use std::time::Instant;
#[test]
fn a_cancel_before_the_deadline_stops_the_job() {
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&runs);
  let cancel = schedule_cancellable(
    Duration::from_millis(50),
    Box::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      None
    }),
  );

  assert!(cancel.cancel(), "the job had not run");
  thread::sleep(dilated(Duration::from_millis(150)));
  assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[test]
fn a_job_that_ran_cannot_be_cancelled_afterwards() {
  let (ran, done) = mpsc::channel();
  let cancel = schedule_cancellable(
    Duration::ZERO,
    Box::new(move || {
      ran.send(()).expect("the test waits for the job");
      None
    }),
  );

  done.recv_timeout(dilated(Duration::from_secs(2))).expect("the job ran");
  assert!(!cancel.cancel(), "a cancel after the job ran does not report success");
}

#[test]
fn a_delivery_runs_off_the_timer_thread_and_a_blocked_one_does_not_delay_the_next_deadline() {
  let (seen, threads) = mpsc::channel::<(&'static str, Option<String>)>();
  let (release, blocked) = mpsc::channel::<()>();
  let blocking = seen.clone();
  let _first = StdExecutionHost.schedule_after(
    Duration::ZERO,
    Box::new(move || {
      blocking.send(("decide", thread::current().name().map(String::from))).expect("the test listens");
      Some(Box::new(move || {
        blocking.send(("deliver", thread::current().name().map(String::from))).expect("the test listens");
        let _released = blocked.recv_timeout(dilated(Duration::from_secs(5)));
      }) as DeadlineJob)
    }),
  );
  let (decide, timer_thread) = threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the decision ran");
  let (deliver, delivery_thread) = threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the delivery ran");
  assert_eq!((decide, deliver), ("decide", "deliver"));
  assert_ne!(timer_thread, delivery_thread, "the delivery runs outside the timer's context");

  let second = seen;
  let _next = StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      second.send(("next", None)).expect("the test listens");
      None
    }),
  );
  let (next, _) =
    threads.recv_timeout(dilated(Duration::from_secs(2))).expect("the next deadline came while a delivery blocks");
  assert_eq!(next, "next");
  release.send(()).expect("the blocked delivery waits");
}

#[test]
fn deliveries_beyond_initial_threads_do_not_starve_another_deadline_delivery() {
  const BLOCKED_DELIVERIES: usize = 3;
  let (entered_tx, entered_rx) = mpsc::channel::<usize>();
  let mut releases = Vec::with_capacity(BLOCKED_DELIVERIES);
  let mut _cancels = Vec::with_capacity(BLOCKED_DELIVERIES + 1);

  for index in 0..BLOCKED_DELIVERIES {
    let entered = entered_tx.clone();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    releases.push(release_tx);
    _cancels.push(StdExecutionHost.schedule_after(
      Duration::ZERO,
      Box::new(move || {
        Some(Box::new(move || {
          let _sent = entered.send(index);
          let _released = release_rx.recv_timeout(dilated(Duration::from_secs(5)));
        }) as DeadlineJob)
      }),
    ));
  }

  for _ in 0..BLOCKED_DELIVERIES {
    entered_rx
      .recv_timeout(dilated(Duration::from_secs(2)))
      .expect("each blocked delivery should start without waiting for earlier blocked deliveries");
  }

  let (delivered_tx, delivered_rx) = mpsc::channel::<()>();
  _cancels.push(StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      Some(Box::new(move || {
        let _sent = delivered_tx.send(());
      }) as DeadlineJob)
    }),
  ));

  let arrived = delivered_rx.recv_timeout(dilated(Duration::from_secs(1)));
  for release in releases {
    let _sent = release.send(());
  }
  arrived.expect("another deadline delivery should not be starved by blocked deliveries");
}

fn block_core_workers(pool: &Arc<DeliveryPool>, count: usize) -> Vec<mpsc::Sender<()>> {
  let (entered_tx, entered_rx) = mpsc::channel::<()>();
  let mut releases = Vec::with_capacity(count);
  for _ in 0..count {
    let entered = entered_tx.clone();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    releases.push(release_tx);
    pool.submit(Box::new(move || {
      let _sent = entered.send(());
      let _released = release_rx.recv_timeout(dilated(Duration::from_secs(5)));
    }));
  }
  for _ in 0..count {
    entered_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("core blocked jobs should start");
  }
  releases
}

#[test]
fn delivery_pool_reuses_idle_workers_without_spawning_extra_threads() {
  let pool = DeliveryPool::new(2, Duration::from_secs(30));
  let releases = block_core_workers(&pool, 2);

  let (done_tx, done_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = done_tx.send(());
  }));
  done_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("third job should run on an on-demand worker");
  assert_eq!(lock(&pool.state).total_workers, 3);

  let wait_idle_deadline = Instant::now() + dilated(Duration::from_secs(1));
  while lock(&pool.state).idle_workers < 1 && Instant::now() < wait_idle_deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  let (reused_tx, reused_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = reused_tx.send(());
  }));
  reused_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("fourth job should reuse the idle worker");
  assert_eq!(lock(&pool.state).total_workers, 3, "reusing an idle worker should not spawn a fourth thread");

  for release in releases {
    let _sent = release.send(());
  }
}

#[test]
fn delivery_pool_retires_excess_idle_workers_after_keep_alive() {
  let pool = DeliveryPool::new(2, Duration::from_millis(50));
  let releases = block_core_workers(&pool, 2);

  let (done_tx, done_rx) = mpsc::channel::<()>();
  pool.submit(Box::new(move || {
    let _sent = done_tx.send(());
  }));
  done_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("third job should run on an on-demand worker");

  let retire_deadline = Instant::now() + dilated(Duration::from_secs(2));
  while lock(&pool.state).total_workers > 2 && Instant::now() < retire_deadline {
    thread::sleep(dilated(Duration::from_millis(10)));
  }
  assert_eq!(lock(&pool.state).total_workers, 2, "excess idle worker should exit after keep-alive");

  for release in releases {
    let _sent = release.send(());
  }
}
