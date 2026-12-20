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
//! `crates/fraktor-actor-adaptor-tokio/specs/tokio_channel.qnt`, through its
//! public API only.
//!
//! The model's `pending` count is read through `has_pending`, which is `true`
//! exactly when the count is above zero. The queue is read through what `poll`
//! returns.

use std::{
  collections::BTreeMap,
  env,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc,
    mpsc::TryRecvError,
    Arc, Weak,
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
  waiter_phase: &'static str,
  last_polled: u32,
  saw_pending_during_closed_drop: Arc<AtomicBool>,
  poll_rx: Option<mpsc::Receiver<(Option<u32>, Duration)>>,
  poll_handle: Option<JoinHandle<()>>,
  completed_timeout: Option<(Option<u32>, Duration)>,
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
      waiter_phase: "ChIdle",
      last_polled: 0,
      saw_pending_during_closed_drop: Arc::new(AtomicBool::new(false)),
      poll_rx: None,
      poll_handle: None,
      completed_timeout: None,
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
    thread::sleep(dilated(Duration::from_millis(10)));
    self.poll_rx = Some(rx);
    self.poll_handle = Some(handle);
  }

  fn step(&mut self, action: &str, next_action: Option<&str>) {
    match action {
      | "init"
      | "initLeakPendingOnClosedPost"
      | "initSignalOnClosedPost"
      | "initLosePostDuringPollWithin"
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
          self.waiter_phase = "ChIdle";
          return;
        }
        let timeout =
          if matches!(next_action, Some("parkPollWithin")) { EMPTY_POLL_TIMEOUT } else { WAKE_POLL_TIMEOUT };
        self.spawn_poll_within(timeout);
        self.waiter_phase = "ChArmed";
      },
      | "parkPollWithin" => {
        if matches!(next_action, Some("timeoutPollWithin")) {
          // Verify the parked `poll_within` has NOT returned early before its deadline.
          let rx = self.poll_rx.as_ref().expect("poll_within receiver exists");
          match rx.try_recv() {
            | Err(TryRecvError::Empty) => {
              self.waiter_phase = "ChParked";
            },
            | Ok((None, elapsed)) if elapsed >= dilated(EMPTY_POLL_TIMEOUT) => {
              // Parent thread was delayed past the deadline; preserve this exact result
              // for `timeoutPollWithin` to verify.
              if let Some(handle) = self.poll_handle.take() {
                handle.join().expect("poll_within thread did not panic");
              }
              self.poll_rx = None;
              self.completed_timeout = Some((None, elapsed));
              self.waiter_phase = "ChParked";
            },
            | Ok((item, elapsed)) => {
              panic!("poll_within returned early ({item:?}) after {elapsed:?} before timeout");
            },
            | Err(TryRecvError::Disconnected) => panic!("poll_within worker disconnected"),
          }
          return;
        }
        let rx = self.poll_rx.take().expect("poll_within receiver exists");
        let (item, elapsed) = rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("poll_within received posted item");
        if let Some(handle) = self.poll_handle.take() {
          handle.join().expect("poll_within thread did not panic");
        }
        assert!(elapsed < dilated(WAKE_POLL_TIMEOUT), "poll_within must wake before its deadline");
        let val = item.expect("posted item must be received by poll_within");
        self.last_polled = val;
        self.waiter_phase = "ChIdle";
      },
      | "wakePollWithin" | "timeoutPollWithin" => {
        let (item, elapsed) = if let Some(completed) = self.completed_timeout.take() {
          completed
        } else {
          let rx = self.poll_rx.take().expect("poll_within receiver exists");
          let received = rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("poll_within finished");
          if let Some(handle) = self.poll_handle.take() {
            handle.join().expect("poll_within thread did not panic");
          }
          received
        };
        if action == "timeoutPollWithin" && item.is_none() {
          let expected = dilated(EMPTY_POLL_TIMEOUT);
          assert!(elapsed >= expected, "poll_within returned None early after {elapsed:?} (< {expected:?})");
        }
        self.last_polled = item.unwrap_or(0);
        self.waiter_phase = "ChIdle";
      },
      | other => panic!("unknown action in tokio_channel trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &ExpectedState) -> Result<(), Diverged> {
    if self.waiter_phase != expected.waiter {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("waiter: expected {}, got {}", expected.waiter, self.waiter_phase),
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
    "pollWithinReceivesPostBetweenArmAndParkTest",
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
    ("losePostDuringPollWithinViolatesInvariantTest", "parkPollWithin", "waiter: expected ChParked, got ChIdle"),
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
