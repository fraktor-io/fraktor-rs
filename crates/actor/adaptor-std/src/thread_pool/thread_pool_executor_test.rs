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

//! Unit tests for the thread pool.

use std::{
  cell::RefCell,
  io,
  num::NonZeroUsize,
  panic,
  sync::mpsc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, Runnable};

use super::{Next, Shared, SubmitOutcome, ThreadPoolConfig, ThreadPoolExecutor};
use crate::tests::{dilated, handed_back, in_a_process_without_threads};

const WAIT: Duration = Duration::from_secs(5);

/// A pool whose threads do not end while a test runs.
fn pool_of(core: usize) -> ThreadPoolExecutor {
  ThreadPoolExecutor::new("pool", ThreadPoolConfig::new(core))
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

/// Runs a task and returns the name of the thread that ran it.
fn run_task(pool: &ThreadPoolExecutor) -> String {
  let (sent, received) = mpsc::channel();
  pool.execute(Runnable::new(move || sent.send(thread_name()).unwrap())).unwrap();
  received.recv_timeout(dilated(WAIT)).expect("the pool runs the task")
}

/// Waits until the pool gives the answer `full`.
fn await_full_throttle(pool: &ThreadPoolExecutor, full: bool) {
  let deadline = Instant::now() + dilated(WAIT);
  while pool.is_at_full_throttle() != full {
    assert!(Instant::now() < deadline, "the pool never answered {full}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

#[test]
fn a_new_pool_has_no_thread_and_is_full() {
  assert!(pool_of(2).is_at_full_throttle());
}

#[test]
fn the_first_task_runs_on_the_first_thread_named_after_the_pool() {
  let pool = ThreadPoolExecutor::new("sys-pekko.actor.default-dispatcher", ThreadPoolConfig::new(2));

  assert_eq!(run_task(&pool), "sys-pekko.actor.default-dispatcher-1");
}

#[test]
fn a_task_gets_a_new_thread_beside_an_idle_one_until_the_core_is_there() {
  let pool = pool_of(2);
  assert_eq!(run_task(&pool), "pool-1");
  await_full_throttle(&pool, false);

  assert_eq!(run_task(&pool), "pool-2", "the second task took the idle thread");
  for _ in 0..8 {
    let name = run_task(&pool);
    assert!(name == "pool-1" || name == "pool-2", "the pool outgrew its core with {name}");
  }
}

#[test]
fn a_pool_is_full_while_all_its_threads_run_a_task() {
  let pool = pool_of(1);
  let (gate, gate_open) = mpsc::channel::<()>();
  pool.execute(Runnable::new(move || gate_open.recv_timeout(dilated(WAIT)).unwrap())).unwrap();
  await_full_throttle(&pool, true);

  gate.send(()).unwrap();

  await_full_throttle(&pool, false);
}

#[test]
fn the_threads_of_a_pool_run_tasks_at_the_same_time() {
  let pool = pool_of(2);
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
  let pool = ThreadPoolExecutor::new("pinned", ThreadPoolConfig::pinned());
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
  let pool = pool_of(1);
  pool.shutdown();
  let (sent, received) = mpsc::channel();

  let refused = handed_back(pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap_err());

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
  let pool = pool_of(1);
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
fn a_shutdown_ends_an_idle_thread_that_would_stay() {
  let pool = ThreadPoolExecutor::new("pool", ThreadPoolConfig::new(1).with_allow_core_timeout(false));
  let (gate, gate_open) = mpsc::channel::<()>();
  let (ended, thread_ended) = mpsc::channel();
  pool.execute(gated_task_that_reports_its_thread_ending(gate_open, ended)).unwrap();
  await_full_throttle(&pool, true);
  gate.send(()).unwrap();
  await_full_throttle(&pool, false);

  pool.shutdown();

  thread_ended.recv_timeout(dilated(WAIT)).expect("the shutdown left the idle thread asleep");
}

#[test]
fn a_task_that_panics_ends_its_thread_and_the_pool_starts_the_next_one() {
  let pool = pool_of(1);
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
  let pool = pool_of(1);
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
  let pool = pool_of(1);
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

#[test]
fn an_idle_thread_ends_and_the_next_task_gets_a_new_one() {
  let config = ThreadPoolConfig::new(1).with_keep_alive_time(dilated(Duration::from_millis(20)));
  let pool = ThreadPoolExecutor::new("pool", config);
  let (gate, gate_open) = mpsc::channel::<()>();
  let (ended, thread_ended) = mpsc::channel();
  pool.execute(gated_task_that_reports_its_thread_ending(gate_open, ended)).unwrap();

  gate.send(()).unwrap();

  thread_ended.recv_timeout(dilated(WAIT)).expect("the thread ends after the keep-alive time");
  assert!(pool.is_at_full_throttle(), "a pool whose threads have all ended is full");
  assert_eq!(run_task(&pool), "pool-2");
}

#[test]
fn the_core_stays_while_it_may_not_time_out() {
  let keep_alive = dilated(Duration::from_millis(5));
  let config = ThreadPoolConfig::new(1).with_keep_alive_time(keep_alive).with_allow_core_timeout(false);
  let pool = ThreadPoolExecutor::new("pool", config);
  assert_eq!(run_task(&pool), "pool-1");

  thread::sleep(keep_alive * 20);

  assert!(!pool.is_at_full_throttle(), "the thread of the core ended");
  assert_eq!(run_task(&pool), "pool-1");
}

#[test]
fn a_core_of_zero_runs_its_tasks_on_one_thread_that_ends_when_idle() {
  let config = ThreadPoolConfig::new(0).with_keep_alive_time(dilated(Duration::from_millis(20)));
  let pool = ThreadPoolExecutor::new("pool", config.with_allow_core_timeout(false));
  let (gate, gate_open) = mpsc::channel::<()>();
  let (ended, thread_ended) = mpsc::channel();
  let (sent, received) = mpsc::channel();
  pool.execute(gated_task_that_reports_its_thread_ending(gate_open, ended)).unwrap();
  pool.execute(Runnable::new(move || sent.send(thread_name()).unwrap())).unwrap();

  gate.send(()).unwrap();

  assert_eq!(received.recv_timeout(dilated(WAIT)).unwrap(), "pool-1", "the pool has a second thread");
  thread_ended.recv_timeout(dilated(WAIT)).expect("a thread beyond the core ends");
}

#[test]
#[should_panic(expected = "needs a keep-alive time above zero")]
fn a_core_that_times_out_needs_a_keep_alive_time() {
  drop(ThreadPoolExecutor::new("pool", ThreadPoolConfig::new(1).with_keep_alive_time(Duration::ZERO)));
}

/// The pauses are around the keep-alive time, so that a task meets a thread that
/// sleeps, one that is about to end, or none.
#[test]
fn every_task_runs_while_the_threads_come_and_go() {
  let keep_alive = dilated(Duration::from_millis(1));
  let pool = ThreadPoolExecutor::new("pool", ThreadPoolConfig::new(2).with_keep_alive_time(keep_alive));
  for step in 0..400 {
    run_task(&pool);
    thread::sleep(keep_alive * (step % 9) / 4);
  }
}

#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn a_task_comes_back_with_the_reason_when_no_thread_starts() {
  if !in_a_process_without_threads(
    "thread_pool::thread_pool_executor::tests::a_task_comes_back_with_the_reason_when_no_thread_starts",
  ) {
    return;
  }
  let pool = pool_of(2);
  let (sent, received) = mpsc::channel();

  let refused = handed_back(pool.execute(Runnable::new(move || sent.send(()).unwrap())).unwrap_err());

  let cause = refused.cause().and_then(|cause| cause.downcast_ref::<io::Error>()).expect("the system gave a reason");
  assert!(cause.to_string().starts_with("failed to start a thread of pool: "), "{cause}");
  assert!(pool.is_at_full_throttle(), "the pool counts a thread that did not start");
  assert!(received.try_recv().is_err(), "the pool ran a task it refused");
  refused.into_task().run();
  received.try_recv().expect("the refused task is the one handed in");
}

/// The main thread plays the thread that the next task brings, because the system starts none.
#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn a_pool_without_a_core_keeps_a_task_that_no_thread_starts_for() {
  if !in_a_process_without_threads(
    "thread_pool::thread_pool_executor::tests::a_pool_without_a_core_keeps_a_task_that_no_thread_starts_for",
  ) {
    return;
  }
  let pool = pool_of(0);
  let (sent, received) = mpsc::channel();
  let later = sent.clone();

  let refused = pool.execute(Runnable::new(move || sent.send("kept").unwrap())).unwrap_err();

  let ExecutionFailure::NoThread(refused) = refused else { panic!("the pool handed the task back") };
  let cause = refused.cause().downcast_ref::<io::Error>().expect("the system gave a reason");
  assert!(cause.to_string().starts_with("failed to start a thread of pool: "), "{cause}");
  assert!(pool.is_at_full_throttle(), "the pool counts a thread that did not start");
  assert!(received.try_recv().is_err(), "the pool ran a task without a thread");

  let next = Runnable::new(move || later.send("next").unwrap());
  let mut started = None;
  let outcome = pool.shared.lock().submit(next, |number| {
    started = Some(number);
    Ok(())
  });
  assert!(matches!(outcome, Ok(SubmitOutcome::Started)));
  let mut task = pool.shared.first(started.expect("the next task brings a thread"));
  for expected in ["kept", "next"] {
    task.take().expect("a task waits").run();
    assert_eq!(received.try_recv(), Ok(expected));
    if expected == "kept" {
      task = pool.shared.take();
    }
  }
}

/// The main thread plays the thread whose task panicked, because the pool has none.
#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn the_panic_hook_hears_of_a_refused_thread_after_a_panic() {
  if !in_a_process_without_threads(
    "thread_pool::thread_pool_executor::tests::the_panic_hook_hears_of_a_refused_thread_after_a_panic",
  ) {
    return;
  }
  let pool = pool_of(1);
  let mut state = pool.shared.lock();
  assert!(matches!(state.submit(Runnable::new(|| {}), |_| Ok(())).unwrap(), SubmitOutcome::Started));
  assert!(matches!(state.begin(1), Next::Run(_)));
  drop(state);
  let (sent, received) = mpsc::channel();
  panic::set_hook(Box::new(move |panicked| sent.send(panicked.to_string()).unwrap()));

  assert!(Shared::replace(&pool.shared), "the thread goes on after its task panicked");

  let report = received.try_recv().expect("nobody hears of the refused thread");
  assert!(report.contains("failed to start a thread of pool: "), "{report}");
  assert!(pool.is_at_full_throttle(), "the pool counts a thread that did not start");
}

#[test]
fn bounded_queue_full_runs_on_calling_thread_and_rejects_after_shutdown() {
  let config = ThreadPoolConfig::new(1).with_max_pool_size(1).with_task_queue_size(NonZeroUsize::new(1));
  let pool = ThreadPoolExecutor::new("bounded", config);
  let (started_tx, started_rx) = mpsc::channel();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();

  // Task 1 occupies the single core thread.
  pool
    .execute(Runnable::new(move || {
      started_tx.send(()).unwrap();
      gate_rx.recv().unwrap();
    }))
    .unwrap();
  started_rx.recv_timeout(dilated(WAIT)).expect("worker started");

  // Task 2 fills the bounded queue of capacity 1.
  let (queued_tx, queued_rx) = mpsc::channel();
  pool.execute(Runnable::new(move || queued_tx.send(thread::current().id()).unwrap())).unwrap();

  // Task 3 overflows the full queue and runs synchronously on the calling thread.
  let caller_id = thread::current().id();
  let (caller_tx, caller_rx) = mpsc::channel();
  pool.execute(Runnable::new(move || caller_tx.send(thread::current().id()).unwrap())).unwrap();
  assert_eq!(caller_rx.try_recv().expect("task ran synchronously on caller"), caller_id);

  // After shutdown, submission is rejected rather than running on the caller.
  pool.shutdown();
  assert!(pool.execute(Runnable::new(|| panic!("must not run after shutdown"))).is_err());

  gate_tx.send(()).unwrap();
  let worker_id = queued_rx.recv_timeout(dilated(WAIT)).expect("queued task finished");
  assert_ne!(worker_id, caller_id);
}

#[test]
fn bounded_queue_full_offer_returns_task_without_running_inline_and_rejects_after_shutdown() {
  let config = ThreadPoolConfig::new(1).with_max_pool_size(1).with_task_queue_size(NonZeroUsize::new(1));
  let pool = ThreadPoolExecutor::new("bounded-offer", config);
  let (started_tx, started_rx) = mpsc::channel();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();

  // Task 1 occupies the single core thread.
  assert!(pool
    .offer(Runnable::new(move || {
      started_tx.send(()).unwrap();
      gate_rx.recv().unwrap();
    }))
    .unwrap()
    .is_none());
  started_rx.recv_timeout(dilated(WAIT)).expect("worker started");

  // Task 2 fills the bounded queue of capacity 1.
  let (queued_tx, queued_rx) = mpsc::channel();
  assert!(pool.offer(Runnable::new(move || queued_tx.send(thread::current().id()).unwrap())).unwrap().is_none());

  // Task 3 overflows and is returned as Ok(Some(task)) without running inline.
  let caller_id = thread::current().id();
  let (overflow_tx, overflow_rx) = mpsc::channel();
  let returned = pool
    .offer(Runnable::new(move || overflow_tx.send(thread::current().id()).unwrap()))
    .unwrap()
    .expect("overflow task returned to caller");
  assert!(overflow_rx.try_recv().is_err(), "offer must not run the overflow task inline");
  returned.run();
  assert_eq!(overflow_rx.try_recv().expect("returned task is the one offered"), caller_id);

  // After shutdown, offer rejects rather than returning Ok(Some(task)).
  pool.shutdown();
  let (late_tx, late_rx) = mpsc::channel();
  let rejected = handed_back(pool.offer(Runnable::new(move || late_tx.send(()).unwrap())).unwrap_err());
  assert!(late_rx.try_recv().is_err(), "offer must not run a task after shutdown");
  rejected.into_task().run();
  late_rx.try_recv().expect("rejected task is the one offered");

  gate_tx.send(()).unwrap();
  let worker_id = queued_rx.recv_timeout(dilated(WAIT)).expect("queued task finished");
  assert_ne!(worker_id, caller_id);
}
