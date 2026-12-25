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

//! Real-path `quint-connect` replay of `../kernel/specs/interface/scheduler_task_hand_over_contract.qnt` (#2396).

use std::io::Error as IoError;
use std::num::NonZeroUsize;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/scheduler_task_hand_over_contract.qnt";
const SEED: &str = "0x2396";
const LIMIT: Duration = Duration::from_secs(3);

fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  slow_scheduled: bool,
  slow_running: bool,
  slow_released: bool,
  fast_scheduled: bool,
  fast_due: bool,
  fast_completed: bool,
  fast_ran_on_dispatcher: bool,
}

struct HandOverDriver {
  system: Option<ActorSystem>,
  timer_thread: Option<ThreadId>,
  slow_started_rx: Option<Receiver<ThreadId>>,
  slow_release_tx: Option<Sender<()>>,
  fast_done_rx: Option<Receiver<ThreadId>>,
  actual: ModelState,
}

impl HandOverDriver {
  fn new() -> Self {
    Self {
      system: None,
      timer_thread: None,
      slow_started_rx: None,
      slow_release_tx: None,
      fast_done_rx: None,
      actual: ModelState {
        slow_scheduled: false,
        slow_running: false,
        slow_released: false,
        fast_scheduled: false,
        fast_due: false,
        fast_completed: false,
        fast_ran_on_dispatcher: false,
      },
    }
  }

  fn reset(&mut self) {
    if let Some(release) = self.slow_release_tx.take() {
      release.send(()).unwrap_or(());
    }
    if let Some(system) = self.system.take() {
      system.terminate();
    }
    let factory = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let system = ActorSystem::with_setup("SchedulerTaskHandOverMbt", Arc::new(ChannelBoundary::new()), setup);

    let (tx, rx) = mpsc::channel();
    let task = Arc::new(FnSchedulerTask::new(move || {
      tx.send(thread::current().id()).unwrap_or(());
    }));
    drop(
      system
        .scheduler()
        .schedule_once(Duration::from_millis(5), task, Arc::new(InlineTaskExecutor::new()))
        .expect("schedule timer probe"),
    );
    let timer_thread = rx.recv_timeout(dilated(LIMIT)).expect("timer thread probe");

    self.system = Some(system);
    self.timer_thread = Some(timer_thread);
    self.slow_started_rx = None;
    self.slow_release_tx = None;
    self.fast_done_rx = None;
    self.actual = ModelState {
      slow_scheduled: false,
      slow_running: false,
      slow_released: false,
      fast_scheduled: false,
      fast_due: false,
      fast_completed: false,
      fast_ran_on_dispatcher: false,
    };
  }
}

impl Drop for HandOverDriver {
  fn drop(&mut self) {
    if let Some(release) = self.slow_release_tx.take() {
      release.send(()).unwrap_or(());
    }
    if let Some(system) = self.system.take() {
      system.terminate();
    }
  }
}

impl State<HandOverDriver> for ModelState {
  fn from_driver(driver: &HandOverDriver) -> Result<Self> {
    Ok(driver.actual.clone())
  }
}

impl ReplayDriver for HandOverDriver {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initRunsInline" => {
        self.reset();
        Ok(())
      },
      | "scheduleSlow" => {
        let system = self.system.as_ref().expect("system initialized");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let task = Arc::new(FnSchedulerTask::new(move || {
          started_tx.send(thread::current().id()).unwrap_or(());
          let _ended = release_rx.lock().expect("lock release").recv_timeout(dilated(LIMIT));
        }));
        drop(
          system
            .scheduler()
            .schedule_once(Duration::from_millis(10), task, system.default_task_executor())
            .expect("schedule slow task"),
        );
        self.slow_started_rx = Some(started_rx);
        self.slow_release_tx = Some(release_tx);
        self.actual.slow_scheduled = true;
        Ok(())
      },
      | "startSlow" => {
        let rx = self.slow_started_rx.take().expect("slow task scheduled");
        let _thread_id = rx.recv_timeout(dilated(LIMIT)).expect("slow task starts");
        self.actual.slow_running = true;
        Ok(())
      },
      | "scheduleFast" => {
        let system = self.system.as_ref().expect("system initialized");
        let (done_tx, done_rx) = mpsc::channel();
        let task = Arc::new(FnSchedulerTask::new(move || {
          done_tx.send(thread::current().id()).unwrap_or(());
        }));
        drop(
          system
            .scheduler()
            .schedule_once(Duration::from_millis(15), task, system.default_task_executor())
            .expect("schedule fast task"),
        );
        self.fast_done_rx = Some(done_rx);
        self.actual.fast_scheduled = true;
        Ok(())
      },
      | "dueFast" => {
        let rx = self.fast_done_rx.take().expect("fast task scheduled");
        let timer_thread = self.timer_thread.expect("timer thread known");
        let fast_thread = rx.recv_timeout(dilated(LIMIT)).expect("fast task runs without waiting for slow task");
        self.actual.fast_due = true;
        self.actual.fast_completed = true;
        self.actual.fast_ran_on_dispatcher = fast_thread != timer_thread;
        Ok(())
      },
      | "releaseSlow" => {
        if let Some(release) = self.slow_release_tx.take() {
          release.send(()).unwrap_or(());
        }
        self.actual.slow_running = false;
        self.actual.slow_released = true;
        Ok(())
      },
      | other => Err(IoError::other(format!("unexpected action {other}")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for HandOverDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn default_task_executor_hand_over_matches_quint_spec() {
  let config = Config {
    test_name: String::from("scheduler_task_hand_over"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("scheduler_task_hand_over".to_owned()),
      init: Some("init".to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(8),
      max_steps: Some(6),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, HandOverDriver::new())
    } else {
      run_test(HandOverDriver::new(), config)
    }
  }
  .expect("positive hand-over traces match real system");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn default_task_executor_hand_over_rejects_inline_mutant() {
  let config = Config {
    test_name: String::from("scheduler_task_hand_over_runs_inline"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("scheduler_task_hand_over".to_owned()),
      init: Some("initRunsInline".to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(8),
      max_steps: Some(6),
      seed: SEED.to_owned(),
    },
  };
  let err = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, HandOverDriver::new())
    } else {
      run_test(HandOverDriver::new(), config)
    }
  }
  .expect_err("real system must reject runsInline mutant");
  let msg = format!("{err:#}");
  assert!(
    msg.contains("fast_completed") || msg.contains("fast_ran_on_dispatcher"),
    "expected fast_completed or fast_ran_on_dispatcher divergence on runsInline mutant, got: {msg}"
  );
}
