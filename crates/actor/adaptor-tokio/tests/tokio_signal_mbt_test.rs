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

//! Replays `crates/actor/adaptor-tokio/specs/interface/tokio_signal_contract.qnt` from
//! `tokio_signal_traces.json` (written by `xtask quint-fixtures tokio_signal`)
//! on a real [`TokioSignal`], through its public API only.
//!
//! `beginWait` calls `wait` on a thread of its own; a wait that has not
//! returned within a short window counts as blocked. `wake` and `timeout` take
//! the next blocked wait to return, whichever it is, and record what it
//! returned. `beginWaitAsync` polls a `wait_async` future once, and `cancel`
//! drops it. After each step the replay compares the blocked waits, the
//! pending future and the counts of `true` and `false` returns with the model.
//! The negative control replays the traces of the mutated models; each must
//! diverge at the wait that shows the mutation.

use std::{
  collections::BTreeMap,
  env,
  future::Future,
  pin::Pin,
  sync::{mpsc, Arc},
  task::{Context, Waker},
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_tokio::TokioSignal;
use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use serde::Deserialize;

const RETURN_WINDOW: Duration = Duration::from_millis(100);
const TIMED_BOUND: Duration = Duration::from_secs(1);
const LONG_BOUND: Duration = Duration::from_secs(5);
const SYNC_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_STEP: Duration = Duration::from_millis(5);

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  blocked: usize,
  pending: bool,
  trues: usize,
  falses: usize,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  detail: String,
}

struct BlockedWait {
  result: mpsc::Receiver<(bool, Duration)>,
  handle: JoinHandle<()>,
  bound: Duration,
}

struct Driver {
  signal: Arc<TokioSignal>,
  blocked: Vec<BlockedWait>,
  pending: Option<Pin<Box<dyn Future<Output = ()>>>>,
  trues: usize,
  falses: usize,
}

impl Driver {
  fn new() -> Self {
    Self { signal: Arc::new(TokioSignal::new()), blocked: Vec::new(), pending: None, trues: 0, falses: 0 }
  }

  fn returned(&mut self, got: bool) {
    if got {
      self.trues += 1;
    } else {
      self.falses += 1;
    }
  }

  fn begin_wait(&mut self, bound: Duration) {
    let signal = Arc::clone(&self.signal);
    let (started_tx, started_rx) = mpsc::channel();
    let (result_tx, result) = mpsc::channel();
    let handle = thread::spawn(move || {
      started_tx.send(()).expect("the replay waits for the start");
      let start = Instant::now();
      let got = signal.wait(bound);
      result_tx.send((got, start.elapsed())).expect("the replay reads the result");
    });
    started_rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("the waiting thread starts");
    match result.recv_timeout(dilated(RETURN_WINDOW)) {
      | Ok((got, _)) => {
        handle.join().expect("the waiting thread does not panic");
        self.returned(got);
      },
      | Err(_) => self.blocked.push(BlockedWait { result, handle, bound }),
    }
  }

  /// The next blocked wait to return, whichever it is, with what it returned,
  /// how long it waited and its bound.
  fn next_return(&mut self) -> (bool, Duration, Duration) {
    let deadline = Instant::now() + dilated(LONG_BOUND + SYNC_TIMEOUT);
    loop {
      let found =
        self.blocked.iter().enumerate().find_map(|(index, wait)| wait.result.try_recv().ok().map(|r| (index, r)));
      if let Some((index, (got, elapsed))) = found {
        let wait = self.blocked.remove(index);
        wait.handle.join().expect("the waiting thread does not panic");
        return (got, elapsed, wait.bound);
      }
      assert!(Instant::now() < deadline, "a blocked wait returns within its bound");
      thread::sleep(POLL_STEP);
    }
  }

  fn step(&mut self, action: &str, timed: bool) {
    match action {
      | "init" => {},
      | "notify" => self.signal.notify(),
      | "beginWait" => self.begin_wait(dilated(if timed { TIMED_BOUND } else { LONG_BOUND })),
      | "wake" => {
        let (got, elapsed, bound) = self.next_return();
        assert!(elapsed < bound, "a notified wait returns before its bound: waited {elapsed:?} of {bound:?}");
        self.returned(got);
      },
      | "timeout" => {
        let (got, elapsed, bound) = self.next_return();
        assert!(got || elapsed >= bound, "a wait that returns false waits out its bound: {elapsed:?} of {bound:?}");
        self.returned(got);
      },
      | "beginWaitAsync" => {
        let signal = Arc::clone(&self.signal);
        let mut future: Pin<Box<dyn Future<Output = ()>>> = Box::pin(async move { signal.wait_async(None).await });
        if future.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready() {
          self.returned(true);
        } else {
          self.pending = Some(future);
        }
      },
      | "cancel" => drop(self.pending.take().expect("a wait_async future is pending")),
      | other => panic!("unknown action in tokio_signal trace: {other}"),
    }
  }

  fn check(&self, step: usize, row: &Row) -> Result<(), Diverged> {
    let observed = [
      ("blocked", self.blocked.len().to_string(), row.blocked.to_string()),
      ("pending", self.pending.is_some().to_string(), row.pending.to_string()),
      ("trues", self.trues.to_string(), row.trues.to_string()),
      ("falses", self.falses.to_string(), row.falses.to_string()),
    ];
    match observed.into_iter().find(|(_, actual, expected)| actual != expected) {
      | Some((field, actual, expected)) => Err(Diverged {
        step,
        action: row.action.clone(),
        detail: format!("{field}: expected {expected}, got {actual}"),
      }),
      | None => Ok(()),
    }
  }
}

impl Drop for Driver {
  fn drop(&mut self) {
    while !self.blocked.is_empty() {
      self.signal.notify();
      self.blocked.retain(|wait| wait.result.try_recv().is_err());
      thread::sleep(POLL_STEP);
    }
  }
}

fn replay(json: &str, name: &str) -> Result<(), Diverged> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).expect("tokio_signal fixture decodes");
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let timed = rows.iter().any(|row| row.action == "timeout");
  let mut driver = Driver::new();
  for (index, row) in rows.iter().enumerate() {
    driver.step(&row.action, timed);
    driver.check(index, row)?;
  }
  Ok(())
}

#[test]
fn tokio_signal_replays_positive_runs() {
  let json = include_str!("tokio_signal_traces.json");
  for run in [
    "notifyBeforeWaitConsumesOnceTest",
    "notifyWhileBlockedWakesWaiterTest",
    "twoBlockedWaitsConsumeOneNotifyTest",
    "cancelPendingWaitKeepsNotifyTest",
    "notifyThenTwoWaitsTest",
  ] {
    replay(json, run)
      .unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_signal_rejects_mutated_models() {
  for (json, run, expected_step, expected_detail) in [
    (
      include_str!("tokio_signal_double_consume_traces.json"),
      "notifyThenTwoWaitsTest",
      3,
      "blocked: expected 0, got 1",
    ),
    (
      include_str!("tokio_signal_consume_on_cancel_traces.json"),
      "cancelPendingWaitKeepsNotifyTest",
      4,
      "blocked: expected 1, got 0",
    ),
  ] {
    let err = replay(json, run).expect_err(&format!("mutated run {run} must diverge from production TokioSignal"));
    assert_eq!(
      (err.step, err.action.as_str(), err.detail.as_str()),
      (expected_step, "beginWait", expected_detail),
      "unexpected divergence for {run}"
    );
  }
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
