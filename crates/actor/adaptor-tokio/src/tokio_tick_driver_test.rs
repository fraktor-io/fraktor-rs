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

//! Unit tests for [`TokioTickDriver`](super::TokioTickDriver) on a paused
//! clock.

use crate::tests::dilated;
use core::future::{poll_fn, Future};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};
use tokio::runtime::Builder;
use tokio::sync::oneshot;

use super::TokioTickDriver;

/// A wheel that reports the scripted outcomes in turn, then the closing one.
/// The second outcome's step sends on `reached`.
use tokio::time;
struct ScriptedTick {
  outcomes: Mutex<VecDeque<TickOutcome>>,
  reached: Mutex<Option<oneshot::Sender<()>>>,
  closed: AtomicBool,
}

impl SchedulerTick for ScriptedTick {
  fn next_tick(&self) -> TickOutcome {
    if self.closed.load(Ordering::SeqCst) {
      return TickOutcome::Stopped;
    }
    let mut outcomes = self.outcomes.lock().unwrap();
    let outcome = outcomes.pop_front().unwrap_or(TickOutcome::Stopped);
    if outcomes.is_empty() {
      if let Some(reached) = self.reached.lock().unwrap().take() {
        match reached.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    }
    outcome
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closed.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::SeqCst)
  }
}

#[test]
fn the_driver_sleeps_on_the_runtime_timer_so_a_paused_clock_skips_the_sleep() {
  const SLEEP: Duration = Duration::from_secs(3600);
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().expect("the runtime builds");
  let (reached, step_after_sleep) = oneshot::channel();
  let wheel = Arc::new(ScriptedTick {
    outcomes: Mutex::new(VecDeque::from([TickOutcome::Sleep(SLEEP), TickOutcome::Advanced])),
    reached: Mutex::new(Some(reached)),
    closed: AtomicBool::new(false),
  });
  let started = Instant::now();

  let driver = TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel));
  let slept = runtime.block_on(async {
    let before = time::Instant::now();
    step_after_sleep.await.expect("the driver steps the wheel past the sleep");
    before.elapsed()
  });
  driver.close();

  assert!(slept >= SLEEP, "the runtime's clock moved past the wheel's sleep");
  assert!(started.elapsed() < dilated(Duration::from_secs(60)), "the thread did not sleep the wheel's sleep");
  assert!(wheel.is_closed());
}

struct ControlledStep {
  entered: Mutex<Option<oneshot::Sender<()>>>,
  release: Mutex<Option<mpsc::Receiver<()>>>,
  completed: AtomicBool,
  closed: AtomicBool,
}

impl ControlledStep {
  fn new() -> (Arc<Self>, oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (entered, in_step) = oneshot::channel();
    let (release, permit) = mpsc::channel();
    let wheel = Arc::new(Self {
      entered: Mutex::new(Some(entered)),
      release: Mutex::new(Some(permit)),
      completed: AtomicBool::new(false),
      closed: AtomicBool::new(false),
    });
    (wheel, in_step, release)
  }
}

impl SchedulerTick for ControlledStep {
  fn next_tick(&self) -> TickOutcome {
    let entered = self.entered.lock().unwrap().take().expect("the step runs once");
    let release = self.release.lock().unwrap().take().expect("the step has a release channel");
    entered.send(()).expect("the test receives the entry");
    match release.recv_timeout(dilated(Duration::from_secs(5))) {
      | Ok(()) | Err(_) => {},
    }
    drop(release);
    self.completed.store(true, Ordering::Release);
    TickOutcome::Stopped
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closed.store(true, Ordering::Release);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

#[test]
fn a_blocking_step_leaves_the_runtime_worker_free() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("the runtime builds");
  let (wheel, in_step, release) = ControlledStep::new();
  let driver = TokioTickDriver::start(runtime.handle(), wheel);

  runtime.block_on(async {
    in_step.await.expect("the step started");
    release.send(()).expect("the runtime ran another task before the blocking step timed out");
  });
  driver.close();
}

#[test]
fn cancelled_and_concurrent_shutdown_waits_preserve_the_join() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (wheel, in_step, release) = ControlledStep::new();
  let weak = Arc::downgrade(&wheel);
  let driver = TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel));

  runtime.block_on(async {
    in_step.await.expect("the step started");
    {
      let mut first = pin!(driver.shutdown());
      let mut second = pin!(driver.shutdown());
      assert!(poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx))).await.is_pending());
      assert!(poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await.is_pending());
    }
    assert!(!wheel.completed.load(Ordering::Acquire));
    release.send(()).expect("the step is still running");
    driver.shutdown().await.expect("the driver joins after a cancelled wait");
    driver.shutdown().await.expect("the join result is retained");
    assert!(wheel.completed.load(Ordering::Acquire));
  });
  drop(wheel);
  drop(driver);
  assert!(weak.upgrade().is_none());
}

struct CloseOnDrop(Weak<TokioTickDriver>);

impl Drop for CloseOnDrop {
  fn drop(&mut self) {
    if let Some(driver) = self.0.upgrade() {
      driver.close();
    }
  }
}

struct ReentrantWheel(Mutex<Option<CloseOnDrop>>);

impl SchedulerTick for ReentrantWheel {
  fn next_tick(&self) -> TickOutcome {
    TickOutcome::Stopped
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    let callback = self.0.lock().unwrap().take();
    drop(callback);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.0.lock().unwrap().is_none()
  }
}

#[test]
fn dropping_a_scheduler_value_can_reenter_close() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let wheel = Arc::new(ReentrantWheel(Mutex::new(None)));
  let driver = Arc::new(TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel)));
  *wheel.0.lock().unwrap() = Some(CloseOnDrop(Arc::downgrade(&driver)));

  runtime.block_on(driver.shutdown()).expect("the driver joins after reentrant close");
  assert!(wheel.is_closed());
}

#[test]
fn panicking_step_is_recovered_and_later_tasks_still_run() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("the runtime builds");
  let (later_tx, later_rx) = oneshot::channel();
  struct PanicThenRun {
    step: AtomicUsize,
    later: Mutex<Option<oneshot::Sender<u32>>>,
    closed: AtomicBool,
  }
  impl SchedulerTick for PanicThenRun {
    fn next_tick(&self) -> TickOutcome {
      if self.closed.load(Ordering::Acquire) {
        return TickOutcome::Stopped;
      }
      match self.step.fetch_add(1, Ordering::AcqRel) {
        | 0 => panic!("step exploded"),
        | 1 => {
          if let Some(tx) = self.later.lock().unwrap().take() {
            match tx.send(99) {
              | Ok(()) | Err(_) => {},
            }
          }
          TickOutcome::Sleep(Duration::from_secs(60))
        },
        | _ => TickOutcome::Sleep(Duration::from_secs(60)),
      }
    }

    fn close(&self) -> Result<(), SchedulerCloseError> {
      self.closed.store(true, Ordering::Release);
      Ok(())
    }

    fn is_closed(&self) -> bool {
      self.closed.load(Ordering::Acquire)
    }
  }

  let wheel = Arc::new(PanicThenRun {
    step: AtomicUsize::new(0),
    later: Mutex::new(Some(later_tx)),
    closed: AtomicBool::new(false),
  });
  let driver = TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel));

  let value = runtime.block_on(async {
    time::timeout(dilated(Duration::from_secs(5)), later_rx)
      .await
      .expect("later step must fire after panicking step")
      .expect("channel receives value")
  });
  assert_eq!(value, 99);
  runtime.block_on(driver.shutdown()).expect("shutdown succeeds cleanly after recovered panic");
  assert!(wheel.is_closed());
}
