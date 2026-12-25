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

//! Model-based replay tests for [`block_until`](crate::wait::block_until) and
//! [`deadline_after`](crate::wait::deadline_after) against
//! `crates/actor/adaptor-tokio/specs/impl/tokio_wait_impl.qnt`.

use crate::tests::dilated;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, JoinHandle, Thread},
  time::{Duration, Instant},
};

use serde::Deserialize;

use crate::wait::{block_until, deadline_after};

const TIMEOUT_TICK_DURATION: Duration = Duration::from_millis(120);
const LONG_DEADLINE_DURATION: Duration = Duration::from_secs(5);
const SYNC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedState {
  has_deadline: bool,
  deadline: usize,
  future_ready: bool,
  phase: String,
  polls: usize,
  future_dropped: bool,
}

#[derive(Debug, Deserialize)]
struct TraceRow {
  action: String,
  s: ExpectedState,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  detail: String,
}

struct SharedFuture {
  ready: AtomicBool,
  self_wake_once: AtomicBool,
  dropped: AtomicBool,
  polls: AtomicUsize,
  waker: Mutex<Option<Waker>>,
  poll_tx: Mutex<mpsc::Sender<(usize, bool)>>,
}

struct ControlledFuture {
  shared: Arc<SharedFuture>,
}

impl Drop for ControlledFuture {
  fn drop(&mut self) {
    self.shared.dropped.store(true, Ordering::SeqCst);
  }
}

impl Future for ControlledFuture {
  type Output = u32;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let count = self.shared.polls.fetch_add(1, Ordering::SeqCst) + 1;
    *self.shared.waker.lock().expect("waker mutex is not poisoned") = Some(cx.waker().clone());
    if self.shared.self_wake_once.swap(false, Ordering::SeqCst) {
      self.shared.ready.store(true, Ordering::SeqCst);
      cx.waker().wake_by_ref();
      let _send_result = self.shared.poll_tx.lock().expect("poll_tx mutex is not poisoned").send((count, false));
      return Poll::Pending;
    }
    // Read `ready` BEFORE notifying the driver so the driver never mutates
    // `ready` before this poll finishes deciding `Pending` vs `Ready`.
    let is_ready = self.shared.ready.load(Ordering::SeqCst);
    let _send_result = self.shared.poll_tx.lock().expect("poll_tx mutex is not poisoned").send((count, is_ready));
    if is_ready {
      Poll::Ready(42)
    } else {
      Poll::Pending
    }
  }
}

struct Driver {
  shared: Arc<SharedFuture>,
  poll_rx: mpsc::Receiver<(usize, bool)>,
  result_rx: Option<mpsc::Receiver<Option<u32>>>,
  worker_thread: Option<Thread>,
  join_handle: Option<JoinHandle<()>>,
  has_deadline: bool,
  deadline_ticks: usize,
  phase: &'static str,
  observed_polls: usize,
}

impl Driver {
  fn new(init: &ExpectedState) -> Self {
    if !init.has_deadline {
      assert_eq!(deadline_after(Duration::MAX), None);
    }
    let (poll_tx, poll_rx) = mpsc::channel();
    let shared = Arc::new(SharedFuture {
      ready: AtomicBool::new(init.future_ready),
      self_wake_once: AtomicBool::new(false),
      dropped: AtomicBool::new(false),
      polls: AtomicUsize::new(0),
      waker: Mutex::new(None),
      poll_tx: Mutex::new(poll_tx),
    });
    Self {
      shared,
      poll_rx,
      result_rx: None,
      worker_thread: None,
      join_handle: None,
      has_deadline: init.has_deadline,
      deadline_ticks: init.deadline,
      phase: "Running",
      observed_polls: 0,
    }
  }

  fn spawn_block_until(&mut self) {
    let shared = Arc::clone(&self.shared);
    let (thread_tx, thread_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();
    let has_deadline = self.has_deadline;
    let deadline_ticks = self.deadline_ticks;
    let handle = thread::spawn(move || {
      thread_tx.send(thread::current()).expect("thread handle channel open");
      let deadline = if !has_deadline {
        None
      } else if deadline_ticks == 0 {
        Some(Instant::now())
      } else if deadline_ticks == 1 {
        deadline_after(dilated(TIMEOUT_TICK_DURATION))
      } else {
        deadline_after(dilated(LONG_DEADLINE_DURATION))
      };
      let outcome = block_until(ControlledFuture { shared }, deadline);
      result_tx.send(outcome).expect("result channel open");
    });
    self.worker_thread = Some(thread_rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("worker started"));
    self.result_rx = Some(result_rx);
    self.join_handle = Some(handle);
  }

  fn observe_after_check_and_poll(&mut self) {
    if self.join_handle.is_none() {
      self.spawn_block_until();
    }
    if self.has_deadline && self.deadline_ticks == 0 {
      self.wait_for_return();
      return;
    }
    if self.shared.ready.load(Ordering::SeqCst) {
      self.wait_for_return();
      return;
    }
    self.observed_polls += 1;
    self.wait_for_poll_or_return(self.observed_polls);
  }

  fn wait_for_poll_or_return(&mut self, target_polls: usize) {
    let deadline = Instant::now() + dilated(SYNC_TIMEOUT);
    loop {
      if let Some(rx) = self.result_rx.as_ref() {
        if let Ok(outcome) = rx.try_recv() {
          self.finish(outcome);
          return;
        }
      }
      while let Ok((count, is_ready)) = self.poll_rx.try_recv() {
        if count >= target_polls && !is_ready {
          thread::sleep(dilated(Duration::from_millis(5)));
          if let Some(rx) = self.result_rx.as_ref() {
            if let Ok(outcome) = rx.try_recv() {
              self.finish(outcome);
              return;
            }
          }
          self.phase = "Parked";
          return;
        }
      }
      assert!(Instant::now() < deadline, "timed out waiting for poll count {target_polls}");
      if let Ok((count, is_ready)) = self.poll_rx.recv_timeout(dilated(Duration::from_millis(10))) {
        if count >= target_polls && !is_ready {
          thread::sleep(dilated(Duration::from_millis(5)));
          if let Some(rx) = self.result_rx.as_ref() {
            if let Ok(outcome) = rx.try_recv() {
              self.finish(outcome);
              return;
            }
          }
          self.phase = "Parked";
          return;
        }
      }
    }
  }

  fn wait_for_return(&mut self) {
    let outcome = self
      .result_rx
      .as_ref()
      .expect("result receiver exists")
      .recv_timeout(dilated(SYNC_TIMEOUT))
      .expect("block_until returned");
    self.finish(outcome);
  }

  fn finish(&mut self, outcome: Option<u32>) {
    self.phase = match outcome {
      | Some(42) => "ReturnedSome",
      | Some(other) => panic!("unexpected output {other}"),
      | None => "ReturnedNone",
    };
    if let Some(handle) = self.join_handle.take() {
      handle.join().expect("worker thread did not panic");
    }
  }

  fn step(&mut self, action: &str, next_action: Option<&str>) {
    if action.starts_with("initWith(") {
      return;
    }
    match action {
      | "checkAndPoll" => self.observe_after_check_and_poll(),
      | "selfWakeInPoll" => {
        self.shared.self_wake_once.store(true, Ordering::SeqCst);
        if self.join_handle.is_none() {
          self.spawn_block_until();
        }
        if next_action.is_none() {
          self.wait_for_return();
        } else {
          let (count, is_ready) = self.poll_rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("self-wake poll observed");
          assert_eq!(count, 1);
          assert!(!is_ready);
          self.phase = "Running";
        }
      },
      | "spuriousUnpark" => {
        self.worker_thread.as_ref().expect("worker thread exists").unpark();
        if next_action.is_none() {
          self.observed_polls += 1;
          self.wait_for_poll_or_return(self.observed_polls);
        } else {
          self.phase = "Running";
        }
      },
      | "wakeFuture" => {
        self.shared.ready.store(true, Ordering::SeqCst);
        let waker = self.shared.waker.lock().expect("waker mutex").clone();
        if let Some(waker) = waker {
          waker.wake();
        } else if let Some(worker) = self.worker_thread.as_ref() {
          worker.unpark();
        }
        if next_action.is_none() {
          self.wait_for_return();
        } else {
          self.phase = "Running";
        }
      },
      | "advanceTime" => {
        thread::sleep(dilated(TIMEOUT_TICK_DURATION + Duration::from_millis(40)));
        self.phase = "Running";
      },
      | "idle" => {},
      | other => panic!("unknown action in tokio_wait trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &ExpectedState) -> Result<(), Diverged> {
    let actual_polls = self.shared.polls.load(Ordering::SeqCst);
    let actual_phase = self.phase;
    if actual_phase != expected.phase {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("phase: expected {}, got {actual_phase}", expected.phase),
      });
    }
    if action != "spuriousUnpark"
      && action != "wakeFuture"
      && action != "selfWakeInPoll"
      && actual_polls != expected.polls
    {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("polls: expected {}, got {actual_polls}", expected.polls),
      });
    }
    let actual_dropped = self.shared.dropped.load(Ordering::SeqCst);
    if !matches!(action, "advanceTime" | "wakeFuture" | "selfWakeInPoll") && actual_dropped != expected.future_dropped {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("futureDropped: expected {}, got {actual_dropped}", expected.future_dropped),
      });
    }
    Ok(())
  }
}

impl Drop for Driver {
  fn drop(&mut self) {
    self.shared.ready.store(true, Ordering::SeqCst);
    if let Some(waker) = self.shared.waker.lock().ok().and_then(|guard| guard.clone()) {
      waker.wake();
    }
    if let Some(worker) = self.worker_thread.as_ref() {
      worker.unpark();
    }
    if let Some(handle) = self.join_handle.take() {
      let _join = handle.join();
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(include_str!("../tests/tokio_wait_traces.json")).expect("tokio_wait fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut driver = Driver::new(&rows[0].s);
  for (idx, row) in rows.iter().enumerate() {
    let next_action = rows.get(idx + 1).map(|next| next.action.as_str());
    driver.step(&row.action, next_action);
    driver.check(idx, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn tokio_wait_replays_positive_runs() {
  for run in [
    "readyBeforeDeadlineReturnsSomeTest",
    "expiredDeadlineReturnsNoneEvenIfReadyTest",
    "pendingFutureTimesOutAtDeadlineTest",
    "wakeFromAnotherThreadEndsBlockTest",
    "spuriousUnparkRepollsUntilWakeTest",
    "withoutDeadlineWaitsForWakeTest",
    "selfWakeInPollRepollsWithoutParkingTest",
  ] {
    replay(run).unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_wait_rejects_negative_control_runs() {
  for (run, expected_action, expected_detail) in [
    ("pollBeforeDeadlineCheckViolatesInvariantTest", "checkAndPoll", "phase: expected ReturnedSome, got ReturnedNone"),
    ("ignoreSpuriousUnparkViolatesInvariantTest", "spuriousUnpark", "phase: expected ReturnedNone, got Parked"),
    ("dropWakeWithoutDeadlineViolatesInvariantTest", "wakeFuture", "phase: expected ReturnedNone, got ReturnedSome"),
    ("dropSelfWakeInPollViolatesInvariantTest", "selfWakeInPoll", "phase: expected Parked, got ReturnedSome"),
  ] {
    let err = replay(run).expect_err(&format!("broken run {run} must diverge from production block_until"));
    assert_eq!(err.action, expected_action, "unexpected divergence action for {run}: {}", err.detail);
    assert!(
      err.detail.contains(expected_detail),
      "unexpected divergence detail for {run}: expected `{expected_detail}` in `{}`",
      err.detail
    );
  }
}
