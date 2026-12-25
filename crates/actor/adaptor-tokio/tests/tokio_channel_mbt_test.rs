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

//! Model-based replay tests for [`TokioChannel`] against
//! `crates/actor/adaptor-tokio/specs/interface/tokio_channel_contract.qnt`, through its
//! public API only.
//!
//! The model's `pending` count is read through `has_pending`, which is `true`
//! exactly when the count is above zero. The queue is read through what `poll`
//! returns. A concurrent post can be consumed before the producer returns,
//! so the replay checks the queue and the result together when the call
//! finishes. The paired in-crate replay controls the precise post schedule.

use std::{
  collections::BTreeMap,
  env,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Weak,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_tokio::TokioChannel;
use fraktor_actor_port::{Transport, WakeSignal};
use serde::Deserialize;

const SYNC_TIMEOUT: Duration = Duration::from_secs(2);
const EMPTY_POLL_TIMEOUT: Duration = Duration::from_millis(80);
const WAKE_POLL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedState {
  pending: usize,
  closed: bool,
  signal_raised: bool,
  waiter: String,
  closed_post_phase: String,
  last_polled: u32,
  dropped_before_rollback: bool,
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

struct TrackedItem {
  id: u32,
  channel: Weak<TokioChannel<TrackedItem>>,
  check_empty_on_drop: bool,
  saw_pending_during_closed_drop: Arc<AtomicBool>,
}

impl Drop for TrackedItem {
  fn drop(&mut self) {
    if self.check_empty_on_drop {
      if let Some(channel) = self.channel.upgrade() {
        if channel.has_pending() {
          self.saw_pending_during_closed_drop.store(true, Ordering::SeqCst);
        }
      }
    }
  }
}

struct Driver {
  channel: Arc<TokioChannel<TrackedItem>>,
  signal: Arc<dyn WakeSignal>,
  next_item: u32,
  closed: bool,
  last_polled: u32,
  saw_pending_during_closed_drop: Arc<AtomicBool>,
  poll_rx: Option<mpsc::Receiver<(Option<u32>, Duration)>>,
  poll_handle: Option<JoinHandle<()>>,
}

impl Driver {
  fn new() -> Self {
    let channel = Arc::new(TokioChannel::<TrackedItem>::new());
    let signal = channel.wake_signal();
    Self {
      channel,
      signal,
      next_item: 1,
      closed: false,
      last_polled: 0,
      saw_pending_during_closed_drop: Arc::new(AtomicBool::new(false)),
      poll_rx: None,
      poll_handle: None,
    }
  }

  fn peek_signal(&self) -> bool {
    if self.signal.wait(Duration::ZERO) {
      self.signal.notify();
      true
    } else {
      false
    }
  }

  fn spawn_poll_within(&mut self, timeout: Duration) {
    let timeout = dilated(timeout);
    let ch = Arc::clone(&self.channel);
    let (started_tx, started_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
      let _started = started_tx.send(());
      let start = Instant::now();
      let item = ch.poll_within(timeout).map(|tracked| tracked.id);
      let _send = tx.send((item, start.elapsed()));
    });
    started_rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("poll_within thread started");
    self.poll_rx = Some(rx);
    self.poll_handle = Some(handle);
  }

  fn step(&mut self, action: &str, next_action: Option<&str>) {
    match action {
      | "init"
      | "initLeakPendingOnClosedPost"
      | "initSignalOnClosedPost"
      | "initDropQueuedOnClose"
      | "initDropBeforePendingRollback" => {},
      | "post" => {
        let item_id = self.next_item;
        self.next_item += 1;
        let check_empty_on_drop = self.closed && !self.channel.has_pending();
        let item = TrackedItem {
          id: item_id,
          channel: Arc::downgrade(&self.channel),
          check_empty_on_drop,
          saw_pending_during_closed_drop: Arc::clone(&self.saw_pending_during_closed_drop),
        };
        self.channel.post(item);
      },
      | "rollbackClosedPost" | "dropRejectedItem" => {},
      | "poll" => {
        self.last_polled = self.channel.poll().map_or(0, |tracked| tracked.id);
      },
      | "consumeSignal" => {
        let was_raised = self.signal.wait(Duration::ZERO);
        assert!(was_raised, "consumeSignal expects raised signal");
      },
      | "close" => {
        self.channel.close();
        self.closed = true;
      },
      | "beginPollWithin" => {
        if self.channel.has_pending() {
          self.last_polled = self.channel.poll_within(Duration::ZERO).map_or(0, |tracked| tracked.id);
          return;
        }
        let timeout =
          if matches!(next_action, Some("timeoutPollWithin")) { EMPTY_POLL_TIMEOUT } else { WAKE_POLL_TIMEOUT };
        self.spawn_poll_within(timeout);
      },
      | "wakePollWithin" | "timeoutPollWithin" => {
        let rx = self.poll_rx.take().expect("poll_within receiver exists");
        let (item, elapsed) = rx.recv_timeout(dilated(WAKE_POLL_TIMEOUT + SYNC_TIMEOUT)).expect("poll_within finished");
        self.poll_handle.take().expect("poll_within started").join().expect("poll_within thread did not panic");
        if action == "timeoutPollWithin" {
          assert!(elapsed >= dilated(EMPTY_POLL_TIMEOUT), "poll_within returned early after {elapsed:?}");
        } else {
          assert!(elapsed < dilated(WAKE_POLL_TIMEOUT), "poll_within must wake before its deadline");
        }
        self.last_polled = item.unwrap_or(0);
      },
      | other => panic!("unknown action in tokio_channel trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &ExpectedState) -> Result<(), Diverged> {
    let waiter = if self.poll_handle.is_some() { "ChWaiting" } else { "ChIdle" };
    if waiter != expected.waiter {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("waiter: expected {}, got {waiter}", expected.waiter),
      });
    }
    if self.closed != expected.closed {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("closed: expected {}, got {}", expected.closed, self.closed),
      });
    }
    if self.last_polled != expected.last_polled {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("lastPolled: expected {}, got {}", expected.last_polled, self.last_polled),
      });
    }
    if self.poll_handle.is_none() && expected.closed_post_phase != "RejectedBeforeRollback" {
      let actual_pending = self.channel.has_pending();
      let expected_pending = expected.pending > 0;
      if actual_pending != expected_pending {
        return Err(Diverged {
          step,
          action: action.to_string(),
          detail: format!("hasPending: expected {expected_pending}, got {actual_pending}"),
        });
      }
    }
    let actual_signal = self.peek_signal();
    if actual_signal != expected.signal_raised {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("signalRaised: expected {}, got {actual_signal}", expected.signal_raised),
      });
    }
    let actual_dropped_before_rollback = self.saw_pending_during_closed_drop.load(Ordering::SeqCst);
    if actual_dropped_before_rollback != expected.dropped_before_rollback {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!(
          "droppedBeforeRollback: expected {}, got {actual_dropped_before_rollback}",
          expected.dropped_before_rollback
        ),
      });
    }
    Ok(())
  }
}

impl Drop for Driver {
  fn drop(&mut self) {
    self.channel.close();
    if let Some(handle) = self.poll_handle.take() {
      let _join = handle.join();
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(include_str!("tokio_channel_traces.json")).expect("tokio_channel fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut driver = Driver::new();
  for (idx, row) in rows.iter().enumerate() {
    let next_action = rows.get(idx + 1).map(|next| next.action.as_str());
    driver.step(&row.action, next_action);
    driver.check(idx, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn tokio_channel_replays_positive_runs() {
  for run in [
    "postPollFifoAndSignalTest",
    "closePreservesQueuedAndRejectsNewPostTest",
    "postToClosedEmptyChannelKeepsPendingZeroAndSignalLowTest",
    "pollWithinReceivesConcurrentPostTest",
    "pollWithinTimesOutEmptyTest",
  ] {
    replay(run).unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_channel_rejects_negative_control_runs() {
  for (run, expected_action, expected_detail) in [
    ("leakPendingOnClosedPostViolatesInvariantTest", "rollbackClosedPost", "hasPending: expected true, got false"),
    ("signalOnClosedPostViolatesInvariantTest", "post", "signalRaised: expected true, got false"),
    ("dropQueuedOnCloseViolatesInvariantTest", "poll", "lastPolled: expected 0, got 1"),
    (
      "dropBeforePendingRollbackViolatesInvariantTest",
      "dropRejectedItem",
      "droppedBeforeRollback: expected true, got false",
    ),
  ] {
    let err = replay(run).expect_err(&format!("broken run {run} must diverge from production TokioChannel"));
    assert_eq!(err.action, expected_action, "unexpected divergence action for {run}: {}", err.detail);
    assert!(
      err.detail.contains(expected_detail),
      "unexpected divergence detail for {run}: expected `{expected_detail}` in `{}`",
      err.detail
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
