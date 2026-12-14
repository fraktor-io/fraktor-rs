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

//! Model-based replay tests for [`TokioSignal`](crate::TokioSignal) against
//! `crates/fraktor-actor-adaptor-tokio/specs/tokio_signal.qnt`.

use crate::tests::dilated;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
  },
  task::Wake,
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use serde::Deserialize;
use tokio::sync::futures::Notified;

use crate::{
  wait::{block_until, deadline_after},
  TokioSignal,
};

const PARK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const TIMEOUT_RECHECK_WAIT: Duration = Duration::from_millis(60);
const SYNC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedState {
  raised: bool,
  has_pending_notified: bool,
  waiter: String,
  second_has_pending_notified: bool,
  second_waiter: String,
  notify_count: usize,
  consume_count: usize,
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

struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct ParkedThread {
  rx: mpsc::Receiver<(bool, Duration)>,
  handle: JoinHandle<()>,
}

struct ParkedNotified<'a> {
  notified: Pin<Box<Notified<'a>>>,
  woken_flag: Arc<FlagWaker>,
}

impl<'a> ParkedNotified<'a> {
  fn new(notified: Notified<'a>) -> Self {
    let woken_flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&woken_flag));
    let mut cx = Context::from_waker(&waker);
    let mut boxed = Box::pin(notified);
    // Register this waiter on `TokioSignal::notify` so `notify_waiters()`
    // genuinely wakes `woken_flag` (whereas `notify_one()` would leave a
    // second waiter unwoken).
    assert!(matches!(boxed.as_mut().poll(&mut cx), Poll::Pending));
    Self { notified: boxed, woken_flag }
  }

  fn was_woken(&self) -> bool {
    self.woken_flag.0.load(Ordering::SeqCst)
  }

  fn poll_ready(&mut self) -> bool {
    let waker = Waker::from(Arc::clone(&self.woken_flag));
    let mut cx = Context::from_waker(&waker);
    matches!(self.notified.as_mut().poll(&mut cx), Poll::Ready(()))
  }
}

struct ParkedAsyncWait<'a> {
  _future: Pin<Box<dyn Future<Output = ()> + 'a>>,
  woken_flag: Arc<FlagWaker>,
}

impl<'a> ParkedAsyncWait<'a> {
  fn new(signal: &'a TokioSignal) -> Self {
    let woken_flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&woken_flag));
    let mut cx = Context::from_waker(&waker);
    let mut boxed: Pin<Box<dyn Future<Output = ()> + 'a>> = Box::pin(signal.wait_async(None));
    assert!(matches!(boxed.as_mut().poll(&mut cx), Poll::Pending));
    Self { _future: boxed, woken_flag }
  }

  fn was_woken(&self) -> bool {
    self.woken_flag.0.load(Ordering::SeqCst)
  }
}

struct Driver<'a> {
  signal: &'a Arc<TokioSignal>,
  waiter_phase: &'static str,
  second_waiter_phase: &'static str,
  notify_count: usize,
  consume_count: usize,
  armed_notified: Option<Notified<'a>>,
  second_armed_notified: Option<Notified<'a>>,
  parked_first_notified: Option<ParkedNotified<'a>>,
  parked_second_notified: Option<ParkedNotified<'a>>,
  parked_async_wait: Option<ParkedAsyncWait<'a>>,
  first_woken_by_notify: bool,
  second_woken_by_notify: bool,
  parked_sync: Option<ParkedThread>,
  second_parked_sync: Option<ParkedThread>,
}

impl<'a> Driver<'a> {
  fn new(signal: &'a Arc<TokioSignal>) -> Self {
    Self {
      signal,
      waiter_phase: "Idle",
      second_waiter_phase: "Idle",
      notify_count: 0,
      consume_count: 0,
      armed_notified: None,
      second_armed_notified: None,
      parked_first_notified: None,
      parked_second_notified: None,
      parked_async_wait: None,
      first_woken_by_notify: false,
      second_woken_by_notify: false,
      parked_sync: None,
      second_parked_sync: None,
    }
  }

  fn spawn_sync_wait(&self, timeout: Duration) -> ParkedThread {
    let timeout = dilated(timeout);
    let sig = Arc::clone(self.signal);
    let (started_tx, started_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
      let _started = started_tx.send(());
      let start = Instant::now();
      let got = sig.wait(timeout);
      let _send = tx.send((got, start.elapsed()));
    });
    started_rx.recv_timeout(dilated(SYNC_TIMEOUT)).expect("waiter thread started");
    thread::sleep(dilated(Duration::from_millis(10)));
    ParkedThread { rx, handle }
  }

  fn finish_parked(parked: ParkedThread) -> (bool, Duration) {
    let result = parked.rx.recv_timeout(dilated(PARK_WAIT_TIMEOUT + SYNC_TIMEOUT)).expect("parked waiter finished");
    parked.handle.join().expect("waiter thread did not panic");
    result
  }

  fn step(&mut self, action: &str, next_action: Option<&str>, next_next_action: Option<&str>) {
    match action {
      | "init"
      | "initLosePreWaitNotify"
      | "initDoubleConsume"
      | "initSkipTimeoutRecheck"
      | "initWakeOnlyOneWaiter"
      | "initConsumeOnCancel" => {},
      | "notify" => {
        if self.waiter_phase == "Parked" && matches!(next_action, Some("timeoutWaiter")) {
          // Exercise `dispatch.rs` line 78: raise `raised` while `block_until` times out.
          self.signal.raised.store(true, Ordering::SeqCst);
          self.first_woken_by_notify = true;
        } else {
          self.signal.notify();
          if let Some(parked) = self.parked_first_notified.as_ref() {
            self.first_woken_by_notify = parked.was_woken();
          } else if let Some(parked) = self.parked_async_wait.as_ref() {
            self.first_woken_by_notify = parked.was_woken();
          } else if self.waiter_phase == "Armed" || self.waiter_phase == "Parked" {
            self.first_woken_by_notify = true;
          }
          if let Some(parked) = self.parked_second_notified.as_ref() {
            self.second_woken_by_notify = parked.was_woken();
          }
        }
        self.notify_count += 1;
      },
      | "beginWait" => {
        let notified = self.signal.notify.notified();
        if self.signal.raised.swap(false, Ordering::SeqCst) {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
          self.first_woken_by_notify = false;
        } else {
          self.armed_notified = Some(notified);
          self.waiter_phase = "Armed";
          self.first_woken_by_notify = false;
        }
      },
      | "parkWaiter" => {
        if let Some(notified) = self.armed_notified.take() {
          if self.first_woken_by_notify {
            let woke = block_until(notified, deadline_after(dilated(Duration::from_millis(50)))).is_some();
            if woke && self.signal.raised.swap(false, Ordering::SeqCst) {
              self.waiter_phase = "GotTrue";
              self.consume_count += 1;
              self.first_woken_by_notify = false;
              return;
            }
          } else if matches!(next_action, Some("beginSecondWait")) {
            // Two-waiter trace: register the real `Notified` waiter so `notify_waiters`
            // waking both waiters and deterministic single-consumption are both observed.
            self.parked_first_notified = Some(ParkedNotified::new(notified));
            self.waiter_phase = "Parked";
            return;
          } else if matches!(next_action, Some("cancelWaiter"))
            || (matches!(next_action, Some("notify")) && matches!(next_next_action, Some("cancelWaiter")))
          {
            // Cancellation trace: drive real `AsyncWakeSignal::wait_async(None)` to `Poll::Pending`
            // so `cancelWaiter` drops the uncompleted future without consuming `raised`.
            drop(notified);
            self.parked_async_wait = Some(ParkedAsyncWait::new(self.signal));
            self.waiter_phase = "Parked";
            return;
          }
        }
        let timeout = if matches!(next_action, Some("timeoutWaiter"))
          || (matches!(next_action, Some("notify")) && matches!(next_next_action, Some("timeoutWaiter")))
        {
          TIMEOUT_RECHECK_WAIT
        } else {
          PARK_WAIT_TIMEOUT
        };
        self.parked_sync = Some(self.spawn_sync_wait(timeout));
        self.waiter_phase = "Parked";
      },
      | "wakeParked" => {
        self.first_woken_by_notify = false;
        if let Some(mut parked) = self.parked_first_notified.take() {
          assert!(parked.poll_ready(), "first waiter Notified must be Ready after notify_waiters");
          if self.signal.wait(Duration::ZERO) {
            self.waiter_phase = "GotTrue";
            self.consume_count += 1;
          } else {
            self.waiter_phase = "Armed";
          }
          return;
        }
        let (got, elapsed) = Self::finish_parked(self.parked_sync.take().expect("first waiter parked"));
        let limit = dilated(PARK_WAIT_TIMEOUT);
        assert!(elapsed < limit, "parked waiter must wake before timeout: waited {elapsed:?}, limit {limit:?}");
        if got {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "Armed";
        }
      },
      | "timeoutWaiter" => {
        let (got, _elapsed) = Self::finish_parked(self.parked_sync.take().expect("first waiter parked"));
        self.first_woken_by_notify = false;
        if got {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "GotFalse";
        }
      },
      | "cancelWaiter" => {
        let parked = self.parked_async_wait.take().expect("async waiter parked");
        drop(parked);
        self.first_woken_by_notify = false;
        self.waiter_phase = "Idle";
      },
      | "beginSecondWait" => {
        let notified = self.signal.notify.notified();
        if self.signal.raised.swap(false, Ordering::SeqCst) {
          self.second_waiter_phase = "GotTrue";
          self.consume_count += 1;
          self.second_woken_by_notify = false;
        } else {
          self.second_armed_notified = Some(notified);
          self.second_waiter_phase = "Armed";
          self.second_woken_by_notify = false;
        }
      },
      | "parkSecondWaiter" => {
        if let Some(notified) = self.second_armed_notified.take() {
          self.parked_second_notified = Some(ParkedNotified::new(notified));
        } else {
          self.second_parked_sync = Some(self.spawn_sync_wait(TIMEOUT_RECHECK_WAIT));
        }
        self.second_waiter_phase = "Parked";
      },
      | "wakeSecondParked" => {
        let mut parked = self.parked_second_notified.take().expect("second waiter Notified parked");
        assert!(parked.poll_ready(), "second waiter Notified must be Ready after notify_waiters");
        self.second_woken_by_notify = false;
        if self.signal.wait(Duration::ZERO) {
          self.second_waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.second_waiter_phase = "Armed";
        }
      },
      | "timeoutSecondWaiter" => {
        let (got, _elapsed) = Self::finish_parked(self.second_parked_sync.take().expect("second waiter parked"));
        self.second_woken_by_notify = false;
        if got {
          self.second_waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.second_waiter_phase = "GotFalse";
        }
      },
      | other => panic!("unknown action in tokio_signal trace: {other}"),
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
    if self.second_waiter_phase != expected.second_waiter {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("secondWaiter: expected {}, got {}", expected.second_waiter, self.second_waiter_phase),
      });
    }
    if self.first_woken_by_notify != expected.has_pending_notified {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!(
          "hasPendingNotified: expected {}, got {}",
          expected.has_pending_notified, self.first_woken_by_notify
        ),
      });
    }
    if self.second_woken_by_notify != expected.second_has_pending_notified {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!(
          "secondHasPendingNotified: expected {}, got {}",
          expected.second_has_pending_notified, self.second_woken_by_notify
        ),
      });
    }
    if self.notify_count != expected.notify_count {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("notifyCount: expected {}, got {}", expected.notify_count, self.notify_count),
      });
    }
    if self.consume_count != expected.consume_count {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("consumeCount: expected {}, got {}", expected.consume_count, self.consume_count),
      });
    }
    if self.parked_sync.is_none() && self.second_parked_sync.is_none() {
      let actual_raised = self.signal.raised.load(Ordering::SeqCst);
      if actual_raised != expected.raised {
        return Err(Diverged {
          step,
          action: action.to_string(),
          detail: format!("raised: expected {}, got {actual_raised}", expected.raised),
        });
      }
    }
    Ok(())
  }
}

impl Drop for Driver<'_> {
  fn drop(&mut self) {
    self.signal.notify();
    if let Some(parked) = self.parked_sync.take() {
      let _join = parked.handle.join();
    }
    if let Some(parked) = self.second_parked_sync.take() {
      let _join = parked.handle.join();
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(include_str!("../tests/tokio_signal_traces.json")).expect("tokio_signal fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let signal = Arc::new(TokioSignal::new());
  let mut driver = Driver::new(&signal);
  for (idx, row) in rows.iter().enumerate() {
    let next_action = rows.get(idx + 1).map(|next| next.action.as_str());
    let next_next_action = rows.get(idx + 2).map(|next| next.action.as_str());
    driver.step(&row.action, next_action, next_next_action);
    driver.check(idx, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn tokio_signal_replays_positive_runs() {
  for run in [
    "notifyBeforeWaitConsumesOnceTest",
    "notifyBetweenArmAndParkIsNotLostTest",
    "notifyWhileParkedWakesWaiterTest",
    "timeoutRecheckCapturesConcurrentNotifyTest",
    "twoParkedWaitersBothWakeAndOneConsumesTest",
    "cancelParkedWaiterPreservesSignalForNextWaiterTest",
  ] {
    replay(run).unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_signal_rejects_negative_control_runs() {
  for (run, expected_action, expected_detail) in [
    ("losePreWaitNotifyViolatesInvariantTest", "notify", "hasPendingNotified: expected false, got true"),
    ("doubleConsumeViolatesInvariantTest", "beginWait", "raised: expected true, got false"),
    ("skipTimeoutRecheckViolatesInvariantTest", "timeoutWaiter", "waiter: expected GotFalse, got GotTrue"),
    ("wakeOnlyOneWaiterViolatesInvariantTest", "notify", "secondHasPendingNotified: expected false, got true"),
    ("consumeOnCancelViolatesInvariantTest", "cancelWaiter", "raised: expected false, got true"),
  ] {
    let err = replay(run).expect_err(&format!("broken run {run} must diverge from production TokioSignal"));
    assert_eq!(err.action, expected_action, "unexpected divergence action for {run}: {}", err.detail);
    assert!(
      err.detail.contains(expected_detail),
      "unexpected divergence detail for {run}: expected `{expected_detail}` in `{}`",
      err.detail
    );
  }
}

#[test]
fn a_parked_waiter_that_runs_out_its_timeout_fails_the_wake_check() {
  let signal = Arc::new(TokioSignal::new());
  let mut driver = Driver::new(&signal);
  driver.parked_sync = Some(driver.spawn_sync_wait(PARK_WAIT_TIMEOUT));
  driver.waiter_phase = "Parked";

  let failure = panic::catch_unwind(AssertUnwindSafe(|| driver.step("wakeParked", None, None)))
    .expect_err("a waiter nobody notified must not pass for one that woke before its timeout");

  let message = failure
    .downcast_ref::<String>()
    .map(String::as_str)
    .or_else(|| failure.downcast_ref::<&str>().copied())
    .unwrap_or_default();
  assert!(
    message.contains("parked waiter must wake before timeout"),
    "the wake check, not another step, must reject the waiter: {message}"
  );
  assert_eq!(driver.waiter_phase, "Parked", "the rejected wake records no outcome");
  assert_eq!(driver.consume_count, 0, "the rejected wake consumes nothing");
}
