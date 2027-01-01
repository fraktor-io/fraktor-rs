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

use crate::tests::dilated;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};

use super::RevolverSchedulerDriver;

/// Work the scripted wheel runs on a step or on closing.
type Work = Box<dyn FnOnce() + Send>;

/// A wheel the test scripts: each step returns the next scripted outcome and
/// runs the work scripted with it, then sleeps once the script runs out. Its
/// close runs the work kept for closing once, as a task that runs on close
/// does. It knows nothing of the kernel.
struct ScriptedTick {
  steps: Mutex<VecDeque<(TickOutcome, Option<Work>)>>,
  on_close: Mutex<Option<Work>>,
  closed: AtomicBool,
  closes: AtomicUsize,
}

impl ScriptedTick {
  fn new(on_close: Option<Work>) -> Self {
    Self {
      steps: Mutex::new(VecDeque::new()),
      on_close: Mutex::new(on_close),
      closed: AtomicBool::new(false),
      closes: AtomicUsize::new(0),
    }
  }

  fn then(self, outcome: TickOutcome, work: Option<Work>) -> Self {
    self.steps.lock().unwrap().push_back((outcome, work));
    self
  }
}

impl SchedulerTick for ScriptedTick {
  fn next_tick(&self) -> TickOutcome {
    if self.closed.load(Ordering::SeqCst) {
      return TickOutcome::Stopped;
    }
    let step = self.steps.lock().unwrap().pop_front();
    match step {
      | Some((outcome, work)) => {
        if let Some(work) = work {
          work();
        }
        outcome
      },
      | None => TickOutcome::Sleep(Duration::from_millis(5)),
    }
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    if !self.closed.swap(true, Ordering::SeqCst) {
      let on_close = self.on_close.lock().unwrap().take();
      if let Some(on_close) = on_close {
        on_close();
      }
    }
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::SeqCst)
  }
}

#[test]
fn driver_executes_scheduled_task_and_close_is_idempotent() {
  let (tx, rx) = mpsc::channel();
  let wheel = Arc::new(
    ScriptedTick::new(None)
      .then(TickOutcome::Sleep(Duration::from_millis(1)), None)
      .then(TickOutcome::Advanced, None)
      .then(
        TickOutcome::Advanced,
        Some(Box::new(move || {
          tx.send(7u32).expect("the test waits for the task");
        })),
      ),
  );
  let driver = RevolverSchedulerDriver::start(Arc::clone(&wheel));

  assert_eq!(rx.recv_timeout(dilated(Duration::from_secs(2))), Ok(7), "the driver steps the wheel past a sleep");
  driver.close();
  driver.close();
  assert!(wheel.is_closed());
}

#[test]
fn driver_drop_closes_scheduler_and_runs_task_run_on_close() {
  let runs = Arc::new(AtomicUsize::new(0));
  let runs_clone = Arc::clone(&runs);
  let wheel = Arc::new(ScriptedTick::new(Some(Box::new(move || {
    runs_clone.fetch_add(1, Ordering::SeqCst);
  }))));

  {
    let _driver = RevolverSchedulerDriver::start(Arc::clone(&wheel));
  }

  assert!(wheel.is_closed(), "dropping the driver closes the wheel");
  assert_eq!(wheel.closes.load(Ordering::SeqCst), 1, "the drop closes the wheel once");
  assert_eq!(runs.load(Ordering::SeqCst), 1, "the work kept for closing runs once");
}

#[test]
fn panicking_step_is_recovered_and_later_tasks_still_run() {
  let (tx, rx) = mpsc::channel();
  let wheel =
    Arc::new(ScriptedTick::new(None).then(TickOutcome::Advanced, Some(Box::new(|| panic!("step exploded")))).then(
      TickOutcome::Advanced,
      Some(Box::new(move || {
        tx.send(42u32).expect("receiver waits for later task");
      })),
    ));
  let driver = RevolverSchedulerDriver::start(Arc::clone(&wheel));

  assert_eq!(
    rx.recv_timeout(dilated(Duration::from_secs(2))),
    Ok(42),
    "driver must survive a panicking step and run later tasks"
  );
  driver.close();
  assert!(wheel.is_closed());
}

#[test]
fn close_gives_up_on_a_step_that_does_not_end() {
  let (release, held) = mpsc::channel::<()>();
  let (started, running) = mpsc::channel();
  let work: Work = Box::new(move || {
    started.send(()).unwrap();
    match held.recv() {
      | Ok(()) | Err(_) => {},
    }
  });
  let wheel = Arc::new(ScriptedTick::new(None).then(TickOutcome::Advanced, Some(work)));
  let driver = Arc::new(RevolverSchedulerDriver::start(wheel));
  running.recv().unwrap();

  let (closed, done) = mpsc::channel();
  let closing = Arc::clone(&driver);
  thread::spawn(move || {
    closing.close();
    match closed.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });
  let in_time = done.recv_timeout(dilated(Duration::from_secs(8))).is_ok();
  release.send(()).unwrap();
  let after_the_step = done.recv_timeout(dilated(Duration::from_secs(8))).is_ok();

  assert!(in_time, "close had not returned after 8 s; it returned once the step had ended: {after_the_step}");
}

#[test]
fn drop_gives_up_on_a_step_that_does_not_end() {
  let (release, held) = mpsc::channel::<()>();
  let (started, running) = mpsc::channel();
  let work: Work = Box::new(move || {
    started.send(()).unwrap();
    match held.recv() {
      | Ok(()) | Err(_) => {},
    }
  });
  let wheel = Arc::new(ScriptedTick::new(None).then(TickOutcome::Advanced, Some(work)));
  let driver = RevolverSchedulerDriver::start(wheel);
  running.recv().unwrap();

  let (dropped, done) = mpsc::channel();
  thread::spawn(move || {
    drop(driver);
    match dropped.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });
  let in_time = done.recv_timeout(dilated(Duration::from_secs(8))).is_ok();
  release.send(()).unwrap();

  assert!(in_time, "dropping the driver had not returned after 8 s");
}

#[test]
fn panicking_close_in_exit_guard_still_wakes_shutdown_promptly() {
  struct PanickingCloseTick {
    exit_close_entered: Mutex<Option<mpsc::Sender<()>>>,
    allow_panic: Mutex<mpsc::Receiver<()>>,
    caller_close_entered: Mutex<Option<mpsc::Sender<()>>>,
    closes: AtomicUsize,
    closed: AtomicBool,
  }

  impl SchedulerTick for PanickingCloseTick {
    fn next_tick(&self) -> TickOutcome {
      TickOutcome::Stopped
    }

    fn close(&self) -> Result<(), SchedulerCloseError> {
      let call = self.closes.fetch_add(1, Ordering::SeqCst);
      if call == 0 {
        if let Some(tx) = self.exit_close_entered.lock().unwrap().take() {
          tx.send(()).unwrap();
        }
        self.allow_panic.lock().unwrap().recv_timeout(dilated(Duration::from_secs(2))).unwrap();
        panic!("custom close exploded");
      }
      self.closed.store(true, Ordering::SeqCst);
      if let Some(tx) = self.caller_close_entered.lock().unwrap().take() {
        tx.send(()).unwrap();
      }
      Ok(())
    }

    fn is_closed(&self) -> bool {
      self.closed.load(Ordering::SeqCst)
    }
  }

  let (exit_close_tx, exit_close_rx) = mpsc::channel();
  let (allow_panic_tx, allow_panic_rx) = mpsc::channel();
  let (caller_close_tx, caller_close_rx) = mpsc::channel();
  let wheel = Arc::new(PanickingCloseTick {
    exit_close_entered: Mutex::new(Some(exit_close_tx)),
    allow_panic: Mutex::new(allow_panic_rx),
    caller_close_entered: Mutex::new(Some(caller_close_tx)),
    closes: AtomicUsize::new(0),
    closed: AtomicBool::new(false),
  });
  let driver = Arc::new(RevolverSchedulerDriver::start(Arc::clone(&wheel)));

  exit_close_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("worker enters ExitGuard::drop close");

  let (done_tx, done_rx) = mpsc::channel();
  let closing = Arc::clone(&driver);
  thread::spawn(move || {
    closing.close();
    match done_tx.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });

  caller_close_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("caller enters driver.close");
  allow_panic_tx.send(()).unwrap();

  let woke_promptly = done_rx.recv_timeout(dilated(Duration::from_secs(1))).is_ok();
  assert!(woke_promptly, "close must wake immediately when ExitGuard::drop catches a panicking SchedulerTick::close");
  assert_eq!(wheel.closes.load(Ordering::SeqCst), 2);
  assert!(wheel.is_closed());
}
