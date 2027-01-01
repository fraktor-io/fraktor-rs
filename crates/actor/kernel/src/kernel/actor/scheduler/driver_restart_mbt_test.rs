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

//! Model-based tests replaying
//! `crates/actor/kernel/specs/impl/scheduler_driver_restart_impl.qnt` against
//! a real [`LightArrayRevolverScheduler`] (#2723).

use alloc::{borrow::ToOwned, boxed::Box, format, string::String, vec::Vec};
use core::any::Any;
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use core::time::Duration;
use std::cell::RefCell;
use std::env;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread;
use std::time::Instant;

use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};
use fraktor_actor_port::{Clock, ExecutionFailure};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{CondvarSignals, RealClock, UnwindCatcher};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerLogEvent,
  SchedulerTask, TaskExecutor,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{dilated, UncheckedSpec};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/scheduler_driver_restart_impl.qnt";
const MAIN: &str = "scheduler_driver_restart_impl";
const SEED: &str = "0x2723";
const SAMPLES: usize = 30;
const STEPS: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  thread_number: i64,
  closed: bool,
  pending_tasks: i64,
  driver_failed_logs: i64,
  goes_on_logs: i64,
  restart_failed_logs: i64,
  uncaught_on_old_thread: i64,
  late_schedule_rejected: bool,
}

#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  walks: usize,
  restarted_walks: usize,
  refused_walks: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

struct ControlledFactory {
  next: Arc<AtomicUsize>,
  refuse_next: Arc<AtomicBool>,
  uncaught: Arc<AtomicI64>,
  active_thread: Arc<AtomicI64>,
}

impl ThreadFactory for ControlledFactory {
  fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
    let number = (self.next.fetch_add(1, Ordering::SeqCst) + 1) as i64;
    let refuse = number > 1 && self.refuse_next.load(Ordering::SeqCst);
    let uncaught = Arc::clone(&self.uncaught);
    let active_thread = Arc::clone(&self.active_thread);
    NewThread::new(format!("lars-mbt-{number}"), move |name| {
      if refuse {
        return Err(NoThread::new("refused by test".into()));
      }
      active_thread.store(number, Ordering::SeqCst);
      thread::Builder::new()
        .name(String::from(name))
        .spawn(move || {
          if panic::catch_unwind(AssertUnwindSafe(task)).is_err() {
            uncaught.fetch_add(1, Ordering::SeqCst);
          }
        })
        .map(|_| ())
        .map_err(|_| NoThread::new("os refused".into()))
    })
  }
}

struct PanickingReportExecutor;

impl TaskExecutor for PanickingReportExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> CoreResult<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    _message: Option<&str>,
    _cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    panic!("report failure exploded");
  }
}

struct PendingMarker(Arc<AtomicI64>);

impl Drop for PendingMarker {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }
}

impl SchedulerTask for PendingMarker {
  fn run(&self) {}
}

struct Replay {
  scheduler: Arc<LightArrayRevolverScheduler>,
  refuse_next: Arc<AtomicBool>,
  active_thread: Arc<AtomicI64>,
  pending_tasks: Arc<AtomicI64>,
  driver_failed_logs: Arc<AtomicI64>,
  goes_on_logs: Arc<AtomicI64>,
  restart_failed_logs: Arc<AtomicI64>,
  uncaught: Arc<AtomicI64>,
  late_schedule_rejected: bool,
}

impl Replay {
  fn new() -> Self {
    let clock = Arc::new(RealClock { origin: Instant::now() });
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(
      SchedulerSettings::new(Duration::from_millis(10)),
      clock as Arc<dyn Clock>,
    ));
    scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
    let driver_failed_logs = Arc::new(AtomicI64::new(0));
    let goes_on_logs = Arc::new(AtomicI64::new(0));
    let restart_failed_logs = Arc::new(AtomicI64::new(0));
    let (df, go, rf) = (Arc::clone(&driver_failed_logs), Arc::clone(&goes_on_logs), Arc::clone(&restart_failed_logs));
    scheduler.set_timer_task_log(Arc::new(move |event| match event {
      | SchedulerLogEvent::DriverFailed { .. } => {
        df.fetch_add(1, Ordering::SeqCst);
      },
      | SchedulerLogEvent::DriverGoesOn => {
        go.fetch_add(1, Ordering::SeqCst);
      },
      | SchedulerLogEvent::DriverRestartFailed { .. } => {
        rf.fetch_add(1, Ordering::SeqCst);
      },
      | _ => {},
    }));
    let pending_tasks = Arc::new(AtomicI64::new(1));
    scheduler
      .schedule_once(
        Duration::from_secs(600),
        Arc::new(PendingMarker(Arc::clone(&pending_tasks))),
        Arc::new(InlineTaskExecutor::new()),
      )
      .expect("schedule long-lived pending task");
    let refuse_next = Arc::new(AtomicBool::new(false));
    let uncaught = Arc::new(AtomicI64::new(0));
    let active_thread = Arc::new(AtomicI64::new(1));
    let factory = Arc::new(ControlledFactory {
      next: Arc::new(AtomicUsize::new(0)),
      refuse_next: Arc::clone(&refuse_next),
      uncaught: Arc::clone(&uncaught),
      active_thread: Arc::clone(&active_thread),
    });
    LightArrayRevolverScheduler::start_background(&scheduler, factory, Some(&CondvarSignals)).expect("start");
    Self {
      scheduler,
      refuse_next,
      active_thread,
      pending_tasks,
      driver_failed_logs,
      goes_on_logs,
      restart_failed_logs,
      uncaught,
      late_schedule_rejected: false,
    }
  }

  fn fail_tick(&mut self, refuse_replacement: bool) {
    let before_uncaught = self.uncaught.load(Ordering::SeqCst);
    self.refuse_next.store(refuse_replacement, Ordering::SeqCst);
    self
      .scheduler
      .schedule_once(
        Duration::from_millis(10),
        Arc::new(FnSchedulerTask::new(|| panic!("boom"))),
        Arc::new(PanickingReportExecutor),
      )
      .expect("schedule failing tick");
    let deadline = Instant::now() + dilated(Duration::from_secs(5));
    while self.uncaught.load(Ordering::SeqCst) == before_uncaught && Instant::now() < deadline {
      thread::sleep(dilated(Duration::from_millis(2)));
    }
    if !refuse_replacement {
      let (tx, rx) = mpsc::channel();
      let tx = StdMutex::new(tx);
      self
        .scheduler
        .schedule_once(
          Duration::from_millis(10),
          Arc::new(FnSchedulerTask::new(move || {
            let _ = tx.lock().unwrap().send(());
          })),
          Arc::new(InlineTaskExecutor::new()),
        )
        .expect("schedule probe on new thread");
      rx.recv_timeout(dilated(Duration::from_secs(5))).expect("replacement thread runs probe");
    }
  }

  fn schedule_after_close(&mut self) {
    let result = self.scheduler.schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(|| {})),
      Arc::new(InlineTaskExecutor::new()),
    );
    self.late_schedule_rejected = matches!(result, Err(ScheduleError::SchedulerShutDown(_)));
  }

  fn observed(&self) -> Observed {
    Observed {
      thread_number: self.active_thread.load(Ordering::SeqCst),
      closed: self.scheduler.is_closed(),
      pending_tasks: self.pending_tasks.load(Ordering::SeqCst),
      driver_failed_logs: self.driver_failed_logs.load(Ordering::SeqCst),
      goes_on_logs: self.goes_on_logs.load(Ordering::SeqCst),
      restart_failed_logs: self.restart_failed_logs.load(Ordering::SeqCst),
      uncaught_on_old_thread: self.uncaught.load(Ordering::SeqCst),
      late_schedule_rejected: self.late_schedule_rejected,
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.scheduler.close().unwrap_or_default();
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> CoreResult<Self, D::Error> {
    Ok(Self { state: Observed::deserialize(deserializer)?, watch: None })
  }
}

impl PartialEq for Watched {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    let mut watch = watch.borrow_mut();
    if !watch.diverged && model.state != real.state {
      watch.diverged = true;
      let action = watch.action.clone();
      watch.found.push(Divergence { action, model: model.state.clone(), real: real.state.clone() });
    }
    true
  }
}

struct DriverRestartDriver {
  replay: Option<Replay>,
  watch: Rc<RefCell<Watch>>,
}

impl State<DriverRestartDriver> for Watched {
  fn from_driver(driver: &DriverRestartDriver) -> Result<Self> {
    let state = driver.replay.as_ref().expect("replay initialized").observed();
    Ok(Self { state, watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for DriverRestartDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut watch = self.watch.borrow_mut();
    action.clone_into(&mut watch.action);
    if action == "init" || action == "initReuseSameThread" {
      (watch.walks, watch.diverged) = (watch.walks + 1, false);
      self.replay = Some(Replay::new());
      return Ok(());
    }
    if watch.diverged {
      return Ok(());
    }
    let replay = self.replay.as_mut().expect("replay initialized");
    match action {
      | "failTickRestartOk" => {
        replay.fail_tick(false);
        watch.restarted_walks += 1;
        Ok(())
      },
      | "failTickRestartRefused" => {
        replay.fail_tick(true);
        watch.refused_walks += 1;
        Ok(())
      },
      | "scheduleAfterClose" => {
        replay.schedule_after_close();
        Ok(())
      },
      | "idle" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DriverRestartDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(spec: &str, init: &str) -> Watch {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = DriverRestartDriver { replay: None, watch: Rc::clone(&watch) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(String::from("step")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let watch = watch.take();
  assert!(watch.walks > 1, "{init} replayed {} walks", watch.walks);
  watch
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_driver_restart_matches_quint_spec() {
  let watch = replay(SPEC, "init");
  assert!(watch.found.is_empty(), "real scheduler diverged from model: {:#?}", watch.found);
  assert!(watch.restarted_walks > 0, "no walk restarted the LARS thread");
  assert!(watch.refused_walks > 0, "no walk exercised refused replacement thread");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_driver_restart_rejects_reuse_same_thread_mutant() {
  let watch = replay(UncheckedSpec::new(SPEC).path(), "initReuseSameThread");
  assert!(!watch.found.is_empty(), "real scheduler must diverge from ReuseSameThread mutant");
  let first = &watch.found[0];
  assert!(
    first.action == "failTickRestartOk" || first.action == "failTickRestartRefused",
    "unexpected divergence action: {first:#?}"
  );
  assert_eq!(first.model.uncaught_on_old_thread, 0, "mutant never rethrows on old thread: {first:#?}");
  assert_eq!(first.real.uncaught_on_old_thread, 1, "real scheduler rethrows on old thread: {first:#?}");
}
