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

//! Unit tests for the fixed thread pool.

use crate::tests::dilated;
use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::panic;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::{DispatcherExecutor, Runnable};

use super::ThreadPoolExecutor;

const WAIT: Duration = Duration::from_secs(5);

fn threads(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).unwrap()
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

#[test]
fn a_task_runs_on_a_thread_named_after_the_pool() {
  let pool = ThreadPoolExecutor::new("sys-pekko.actor.default-dispatcher", threads(2));
  let (sent, received) = mpsc::channel();

  pool.execute(Runnable::new(move || sent.send(thread_name()).unwrap())).unwrap();

  let name = received.recv_timeout(dilated(WAIT)).unwrap();
  assert!(name == "sys-pekko.actor.default-dispatcher-1" || name == "sys-pekko.actor.default-dispatcher-2", "{name}");
}

#[test]
fn the_threads_of_a_pool_run_tasks_at_the_same_time() {
  let pool = ThreadPoolExecutor::new("pool", threads(2));
  let (started, starts) = mpsc::channel();
  let (release_first, first_released) = mpsc::channel::<()>();
  let (release_second, second_released) = mpsc::channel::<()>();
  for released in [first_released, second_released] {
    let started = started.clone();
    pool
      .execute(Runnable::new(move || {
        started.send(()).unwrap();
        released.recv_timeout(dilated(WAIT)).unwrap();
      }))
      .unwrap();
  }

  starts.recv_timeout(dilated(WAIT)).unwrap();
  starts.recv_timeout(dilated(WAIT)).expect("the second task waits for the first: the pool runs one at a time");
  release_first.send(()).unwrap();
  release_second.send(()).unwrap();
}

#[test]
fn a_pool_of_one_thread_runs_its_tasks_in_order_on_that_thread() {
  let pool = ThreadPoolExecutor::new("pinned", threads(1));
  let (sent, received) = mpsc::channel();
  for i in 0..20 {
    let sent = sent.clone();
    pool.execute(Runnable::new(move || sent.send((i, thread_name())).unwrap())).unwrap();
  }

  let ran: Vec<_> = (0..20).map(|_| received.recv_timeout(dilated(WAIT)).unwrap()).collect();
  assert_eq!(ran.iter().map(|(i, _)| *i).collect::<Vec<_>>(), (0..20).collect::<Vec<_>>());
  assert!(ran.iter().all(|(_, name)| name == "pinned-1"), "{ran:?}");
}

#[test]
fn a_pool_that_was_shut_down_refuses_a_task_and_hands_it_back() {
  let pool = ThreadPoolExecutor::new("pool", threads(1));
  pool.shutdown();
  let (sent, received) = mpsc::channel();

  let refused = pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap_err();

  assert!(received.try_recv().is_err(), "the pool ran a task it refused");
  refused.into_task().run();
  received.try_recv().expect("the refused task is the one handed in");
}

/// Sends on `ended` when the thread that runs this ends.
struct ExitNotice(mpsc::Sender<()>);

impl Drop for ExitNotice {
  fn drop(&mut self) {
    let _ = self.0.send(());
  }
}

thread_local! {
  static EXIT_NOTICE: RefCell<Option<ExitNotice>> = const { RefCell::new(None) };
}

/// A task that blocks until `gate` opens and then arranges for `ended` to
/// hear when its thread ends.
fn gated_task_that_reports_its_thread_ending(gate: mpsc::Receiver<()>, ended: mpsc::Sender<()>) -> Runnable {
  Runnable::new(move || {
    EXIT_NOTICE.with(|notice| *notice.borrow_mut() = Some(ExitNotice(ended)));
    gate.recv_timeout(dilated(WAIT)).unwrap();
  })
}

#[test]
fn a_shutdown_lets_the_queued_tasks_run_and_then_ends_the_threads() {
  let pool = ThreadPoolExecutor::new("pool", threads(1));
  let (gate, gate_open) = mpsc::channel::<()>();
  let (ended, thread_ended) = mpsc::channel();
  let (sent, received) = mpsc::channel();
  pool.execute(gated_task_that_reports_its_thread_ending(gate_open, ended)).unwrap();
  for i in 0..3 {
    let sent = sent.clone();
    pool.execute(Runnable::new(move || sent.send(i).unwrap())).unwrap();
  }

  pool.shutdown();
  gate.send(()).unwrap();

  let ran: Vec<_> = (0..3).map(|_| received.recv_timeout(dilated(WAIT)).unwrap()).collect();
  assert_eq!(ran, vec![0, 1, 2]);
  thread_ended.recv_timeout(dilated(WAIT)).expect("the thread ends once the queue is empty");
}

#[test]
fn a_task_that_panics_ends_its_thread_and_the_pool_starts_the_next_one() {
  let pool = ThreadPoolExecutor::new("pool", threads(1));
  let (sent, received) = mpsc::channel();

  pool.execute(Runnable::new(|| panic!("a task panics"))).unwrap();
  pool.execute(Runnable::new(move || sent.send(thread_name()).unwrap())).unwrap();

  assert_eq!(received.recv_timeout(dilated(WAIT)).unwrap(), "pool-2");
}

/// A panic payload whose drop waits until a later task releases it, longer
/// than the tests wait.
struct PayloadThatWaits(mpsc::Receiver<()>);

impl Drop for PayloadThatWaits {
  fn drop(&mut self) {
    let _ = self.0.recv_timeout(dilated(WAIT * 2));
  }
}

#[test]
fn the_pool_hands_over_to_the_next_thread_before_it_drops_the_payload_of_a_panic() {
  let pool = ThreadPoolExecutor::new("pool", threads(1));
  let (release, released) = mpsc::channel();
  let (sent, received) = mpsc::channel();

  pool.execute(Runnable::new(move || panic::panic_any(PayloadThatWaits(released)))).unwrap();
  pool
    .execute(Runnable::new(move || {
      release.send(()).unwrap();
      sent.send(thread_name()).unwrap();
    }))
    .unwrap();

  assert_eq!(received.recv_timeout(dilated(WAIT)).expect("the payload's drop held the only thread"), "pool-2");
}

#[test]
fn dropping_the_pool_shuts_it_down_after_its_queued_tasks() {
  let pool = ThreadPoolExecutor::new("pool", threads(1));
  let (gate, gate_open) = mpsc::channel::<()>();
  let (ended, thread_ended) = mpsc::channel();
  let (sent, received) = mpsc::channel();
  pool.execute(gated_task_that_reports_its_thread_ending(gate_open, ended)).unwrap();
  pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap();

  drop(pool);
  gate.send(()).unwrap();

  received.recv_timeout(dilated(WAIT)).expect("a task queued before the drop still runs");
  thread_ended.recv_timeout(dilated(WAIT)).expect("the drop asked the thread to end");
}
