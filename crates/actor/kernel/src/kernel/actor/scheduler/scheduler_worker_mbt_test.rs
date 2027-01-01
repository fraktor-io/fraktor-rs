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

//! #1513: replays `crates/actor/kernel/specs/impl/scheduler_worker_impl.qnt` traces
//! (written by scripts/quint_run_fixtures.py) on a real
//! [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler)
//! with its background driver on a real clock. Each tick of a run is a task
//! that comes due at once and holds the driver until the trace ends it, as
//! it returns, fails, or fails while the log fails too. `close` runs on a
//! thread of its own, or in the tick's task itself (`closeFromTick`). Where the driver and `close` are, what ran and what
//! the scheduler logged are compared with the trace after every step.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use serde::Deserialize;
use spin::Mutex;

use super::{dilated, std_threads, CondvarSignals, RealClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, LightArrayRevolverScheduler, Scheduler, SchedulerLogEvent, TaskExecutor,
};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::UnwindCatcher;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::{Clock, ExecutionFailure};

/// How long a step may take to settle, and how long a tick waits at most.
const SETTLE: Duration = Duration::from_secs(2);
const LIMIT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  worker: String,
  closer: String,
  tick_runs: i64,
  on_close_runs: i64,
  task_failed_logs: i64,
  driver_failed_logs: i64,
  goes_on_logs: i64,
  timeout_logs: i64,
}

/// What the replay sees after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  worker: String,
  closer: String,
  tick_runs: i64,
  on_close_runs: i64,
  task_failed_logs: i64,
  driver_failed_logs: i64,
  goes_on_logs: i64,
  timeout_logs: i64,
}

impl State {
  fn expected(&self) -> Seen {
    Seen {
      worker: self.worker.clone(),
      closer: self.closer.clone(),
      tick_runs: self.tick_runs,
      on_close_runs: self.on_close_runs,
      task_failed_logs: self.task_failed_logs,
      driver_failed_logs: self.driver_failed_logs,
      goes_on_logs: self.goes_on_logs,
      timeout_logs: self.timeout_logs,
    }
  }
}

/// The first step a run parts from its trace at.
#[derive(Debug)]
struct Divergence {
  action: String,
  expected: Seen,
  seen: Seen,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
  Cleanly,
  WithTaskFailure,
  WithLogFailure,
  /// The task closes the scheduler, then waits for how it ends.
  Close,
}

/// The scheduler of a run, its driver's tick and its `close`.
struct Rig {
  scheduler: Arc<LightArrayRevolverScheduler>,
  executor: Arc<dyn TaskExecutor>,
  ends: Vec<mpsc::Sender<End>>,
  in_tick: Arc<AtomicBool>,
  tick_runs: Arc<AtomicUsize>,
  on_close_runs: Arc<AtomicUsize>,
  logged: Arc<Mutex<Vec<SchedulerLogEvent>>>,
  break_log: Arc<AtomicBool>,
  closer: Option<JoinHandle<()>>,
  /// The tick's task called `close`, and whether that `close` returned.
  closing_in_tick: Arc<AtomicBool>,
  closed_in_tick: Arc<AtomicBool>,
  /// How many calls of `close` returned the timeout to their caller.
  close_timeouts: Arc<AtomicUsize>,
}

/// Closes `scheduler`, and counts the timeout that `close` returns.
fn close_counting(scheduler: &LightArrayRevolverScheduler, timeouts: &AtomicUsize) {
  if let Err(SchedulerCloseError::TimedOut { .. }) = scheduler.close() {
    timeouts.fetch_add(1, Ordering::SeqCst);
  }
}

impl Rig {
  fn new(shutdown_timeout: Duration) -> Self {
    let clock = Arc::new(RealClock { origin: Instant::now() });
    let settings = SchedulerSettings::new(Duration::from_millis(10)).with_shutdown_timeout(shutdown_timeout);
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, clock as Arc<dyn Clock>));
    scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
    let logged = Arc::new(Mutex::new(Vec::new()));
    let break_log = Arc::new(AtomicBool::new(false));
    let log_target = Arc::clone(&logged);
    scheduler.set_timer_task_log(Arc::new(move |event| {
      log_target.lock().push(event);
    }));
    struct ReportingExecutor {
      logged: Arc<Mutex<Vec<SchedulerLogEvent>>>,
      break_log: Arc<AtomicBool>,
    }
    impl TaskExecutor for ReportingExecutor {
      fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
        task();
        Ok(())
      }

      fn report_failure_with_cause(
        &self,
        message: Option<&str>,
        cause_type: &'static str,
        cause: Option<Box<dyn Any + Send>>,
      ) {
        let fails = self.break_log.swap(false, Ordering::SeqCst);
        if !fails {
          self.logged.lock().push(SchedulerLogEvent::TaskFailed {
            message: message.map(String::from),
            cause_type,
            payload: cause,
          });
        }
        assert!(!fails, "the log failed");
      }
    }
    let executor: Arc<dyn TaskExecutor> =
      Arc::new(ReportingExecutor { logged: Arc::clone(&logged), break_log: Arc::clone(&break_log) });
    let on_close_runs = Arc::new(AtomicUsize::new(0));
    let runs = Arc::clone(&on_close_runs);
    scheduler
      .schedule_once(
        Duration::from_secs(60),
        Arc::new(FnSchedulerTask::run_on_close(move || {
          runs.fetch_add(1, Ordering::SeqCst);
        })),
        Arc::clone(&executor),
      )
      .expect("the task run on close is scheduled");
    LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(std_threads()), Some(&CondvarSignals))
      .expect("the thread starts");
    Self {
      scheduler,
      executor,
      ends: Vec::new(),
      in_tick: Arc::new(AtomicBool::new(false)),
      tick_runs: Arc::new(AtomicUsize::new(0)),
      on_close_runs,
      logged,
      break_log,
      closer: None,
      closing_in_tick: Arc::new(AtomicBool::new(false)),
      closed_in_tick: Arc::new(AtomicBool::new(false)),
      close_timeouts: Arc::new(AtomicUsize::new(0)),
    }
  }

  /// A task comes due and holds the driver until `end_tick`.
  fn begin_tick(&mut self) {
    let (end, ended) = mpsc::channel();
    self.ends.push(end);
    let ended = StdMutex::new(ended);
    let in_tick = Arc::clone(&self.in_tick);
    let tick_runs = Arc::clone(&self.tick_runs);
    let break_log = Arc::clone(&self.break_log);
    let scheduler: Weak<LightArrayRevolverScheduler> = Arc::downgrade(&self.scheduler);
    let closing = Arc::clone(&self.closing_in_tick);
    let closed = Arc::clone(&self.closed_in_tick);
    let timeouts = Arc::clone(&self.close_timeouts);
    self
      .scheduler
      .schedule_once(
        Duration::from_millis(1),
        Arc::new(FnSchedulerTask::new(move || {
          in_tick.store(true, Ordering::SeqCst);
          let ended = ended.lock().unwrap();
          let mut end = ended.recv_timeout(dilated(LIMIT)).unwrap_or(End::Cleanly);
          if end == End::Close {
            closing.store(true, Ordering::SeqCst);
            if let Some(scheduler) = scheduler.upgrade() {
              close_counting(&scheduler, &timeouts);
            }
            closed.store(true, Ordering::SeqCst);
            end = ended.recv_timeout(dilated(LIMIT)).unwrap_or(End::Cleanly);
          }
          tick_runs.fetch_add(1, Ordering::SeqCst);
          in_tick.store(false, Ordering::SeqCst);
          if end == End::WithLogFailure {
            break_log.store(true, Ordering::SeqCst);
          }
          assert!(end == End::Cleanly, "the task failed");
        })),
        Arc::clone(&self.executor),
      )
      .expect("the tick's task is scheduled");
  }

  fn end_tick(&self, end: End) {
    self.ends.last().expect("a tick in progress").send(end).expect("the tick's task listens");
  }

  /// Closes the scheduler on a thread of its own.
  fn close(&mut self) {
    let scheduler = Arc::clone(&self.scheduler);
    let timeouts = Arc::clone(&self.close_timeouts);
    self.closer = Some(thread::spawn(move || close_counting(&scheduler, &timeouts)));
    self.await_stopped();
  }

  /// Ends a step that closes the scheduler once `close` stopped it, as the
  /// spec's close does in one step, so that the next step sees it stopped.
  fn await_stopped(&self) {
    let deadline = Instant::now() + dilated(SETTLE);
    while !self.scheduler.is_closed() && Instant::now() < deadline {
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }

  fn count(&self, kind: fn(&SchedulerLogEvent) -> bool) -> i64 {
    i64::try_from(self.logged.lock().iter().filter(|event| kind(event)).count()).expect("a small count")
  }

  fn see(&self) -> Seen {
    let timeouts = i64::try_from(self.close_timeouts.load(Ordering::SeqCst)).expect("a small count");
    let in_tick_closer = if !self.closing_in_tick.load(Ordering::SeqCst) {
      None
    } else if !self.closed_in_tick.load(Ordering::SeqCst) {
      Some("waiting")
    } else if timeouts > 0 {
      Some("timedOut")
    } else {
      Some("returned")
    };
    let closer = in_tick_closer.unwrap_or(match &self.closer {
      | None => "idle",
      | Some(closer) if !closer.is_finished() => "waiting",
      | Some(_) if timeouts > 0 => "timedOut",
      | Some(_) => "returned",
    });
    let worker = if self.in_tick.load(Ordering::SeqCst) {
      "inTick"
    } else if self.scheduler.is_closed() {
      "gone"
    } else {
      "sleeping"
    };
    Seen {
      worker: String::from(worker),
      closer: String::from(closer),
      tick_runs: i64::try_from(self.tick_runs.load(Ordering::SeqCst)).expect("a small count"),
      on_close_runs: i64::try_from(self.on_close_runs.load(Ordering::SeqCst)).expect("a small count"),
      task_failed_logs: self.count(|event| matches!(event, SchedulerLogEvent::TaskFailed { .. })),
      driver_failed_logs: self.count(|event| matches!(event, SchedulerLogEvent::DriverFailed { .. })),
      goes_on_logs: self.count(|event| matches!(event, SchedulerLogEvent::DriverGoesOn)),
      timeout_logs: timeouts,
    }
  }

  /// Ends every tick and `close`, and returns the callers that did not end
  /// within `SETTLE`.
  fn finish(mut self) -> Option<String> {
    for end in &self.ends {
      end.send(End::Cleanly).unwrap_or_default();
    }
    let closer = self.closer.take();
    let deadline = Instant::now() + dilated(SETTLE);
    let ended = closer.is_none_or(|closer| {
      while !closer.is_finished() && Instant::now() < deadline {
        thread::sleep(dilated(Duration::from_millis(1)));
      }
      closer.is_finished()
    });
    self.scheduler.close().expect("the scheduler has stopped before");
    (!ended).then(|| String::from("close did not end"))
  }
}

/// Does each action of `states` on a fresh scheduler, and returns the first
/// step the scheduler does not match.
fn divergence(states: &[State]) -> Option<Divergence> {
  let times_out = states.iter().any(|state| state.action == "closeTimesOut");
  let timeout = if times_out { dilated(Duration::from_millis(200)) } else { dilated(LIMIT) };
  let mut rig = Rig::new(timeout);
  let mut found = None;
  for state in states {
    match state.action.as_str() {
      | "init" | "initCloseDoesNotWait" | "initDriverDies" | "closeTimesOut" => {},
      | "beginTick" => rig.begin_tick(),
      | "endTickCleanly" => rig.end_tick(End::Cleanly),
      | "endTickWithTaskFailure" => rig.end_tick(End::WithTaskFailure),
      | "endTickWithLogFailure" => rig.end_tick(End::WithLogFailure),
      | "close" => rig.close(),
      | "closeFromTick" => {
        rig.end_tick(End::Close);
        rig.await_stopped();
      },
      | other => panic!("the replay has no action {other}"),
    }
    let expected = state.expected();
    let deadline = Instant::now() + dilated(SETTLE);
    let seen = loop {
      let seen = rig.see();
      if seen == expected || Instant::now() >= deadline {
        break seen;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    };
    if seen != expected {
      found = Some(Divergence { action: state.action.clone(), expected, seen });
      break;
    }
  }
  let stuck = rig.finish();
  assert!(stuck.is_none(), "{stuck:?}");
  found
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  close_waits_for_the_tick_test: Vec<State>,
  close_times_out_test: Vec<State>,
  close_between_ticks_test: Vec<State>,
  failing_task_test: Vec<State>,
  failing_log_test: Vec<State>,
  failing_log_while_closing_test: Vec<State>,
  close_from_its_own_tick_times_out_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CloseDoesNotWait {
  close_does_not_wait_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriverDies {
  driver_dies_test: Vec<State>,
}

#[test]
fn scheduler_worker_replays_on_the_scheduler() {
  let traces = itf::from_str::<Traces>(include_str!("../../../../../bundle/tests/scheduler_worker_traces.json"))
    .expect("decode the scheduler worker traces");
  let runs = vec![
    ("closeWaitsForTheTickTest", traces.close_waits_for_the_tick_test),
    ("closeTimesOutTest", traces.close_times_out_test),
    ("closeBetweenTicksTest", traces.close_between_ticks_test),
    ("failingTaskTest", traces.failing_task_test),
    ("failingLogTest", traces.failing_log_test),
    ("failingLogWhileClosingTest", traces.failing_log_while_closing_test),
    ("closeFromItsOwnTickTimesOutTest", traces.close_from_its_own_tick_times_out_test),
  ];
  for (name, states) in runs {
    if let Some(divergence) = divergence(&states) {
      panic!("{name}: {divergence:?}");
    }
  }
}

// Negative controls: each broken mode parts from the real scheduler at the
// step it changes, in the state it changes.
#[test]
fn scheduler_worker_replay_rejects_each_broken_mode() {
  let close_does_not_wait = itf::from_str::<CloseDoesNotWait>(include_str!(
    "../../../../../bundle/tests/scheduler_worker_close_does_not_wait_traces.json"
  ))
  .expect("decode the closeDoesNotWait traces");
  let driver_dies =
    itf::from_str::<DriverDies>(include_str!("../../../../../bundle/tests/scheduler_worker_driver_dies_traces.json"))
      .expect("decode the driverDies traces");

  let parted = divergence(&close_does_not_wait.close_does_not_wait_test).expect("closeDoesNotWait parts");
  assert_eq!(parted.action, "close", "{parted:?}");
  assert_eq!((parted.expected.closer.as_str(), parted.seen.closer.as_str()), ("returned", "waiting"), "{parted:?}");

  let parted = divergence(&driver_dies.driver_dies_test).expect("driverDies parts");
  assert_eq!(parted.action, "endTickWithLogFailure", "{parted:?}");
  assert_eq!((parted.expected.worker.as_str(), parted.seen.worker.as_str()), ("dead", "sleeping"), "{parted:?}");
  assert_eq!((parted.expected.driver_failed_logs, parted.seen.driver_failed_logs), (0, 1), "{parted:?}");
  assert_eq!(parted.seen.goes_on_logs, 1, "{parted:?}");
}
