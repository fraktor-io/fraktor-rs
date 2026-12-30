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

//! Replays `specs/impl/actor_graph_interpreter_driver_lifecycle_impl.qnt` against
//! `ActorOutputBoundary` and `GraphInterpreterShell`.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc, Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  error::{SpecViolationError, StreamError},
  fusing::GraphInterpreterShell,
  interpreter::GraphInterpreter,
  stage::StageLogic,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/impl/actor_graph_interpreter_driver_lifecycle_impl.qnt";
const CACHE: &str = "actor_graph_interpreter_driver_lifecycle_impl";

const RUNS: &[(&str, usize)] = &[("lateCancelTest", 3), ("completeTimerTest", 3), ("abortTimerTest", 3)];

const MUTANTS: &[(&str, &str)] = &[
  ("mutantSkipTerminalCancelTest", "step 2 InstallHooks.notifications: expected 0, got 1"),
  ("mutantClearBeforeStopCompleteTest", "step 2 Shutdown.queued: expected 1, got 0"),
  ("mutantClearBeforeStopAbortTest", "step 2 Shutdown.queued: expected 1, got 0"),
];

struct ZeroRequestSubscriber {
  errors: Arc<AtomicUsize>,
}

impl Subscriber<i32> for ZeroRequestSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(0)
  }

  fn on_next(&self, _: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, err: StreamError) -> Result<(), StreamError> {
    if err.downcast_ref::<SpecViolationError>().is_some() {
      self.errors.fetch_add(1, SeqCst);
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Observation {
  cancelled: bool,
  errors: usize,
  notifications: usize,
  queued: usize,
  aborted: bool,
  stopped: bool,
}

struct DriverLifecycle {
  boundary: Arc<ActorOutputBoundary<i32>>,
  errors: Arc<AtomicUsize>,
  notifications: Arc<AtomicUsize>,
  timers: StageTimerRegistry,
  post_stop_queued: mpsc::Receiver<usize>,
  shell: GraphInterpreterShell,
  seen: Observation,
}

impl Default for DriverLifecycle {
  fn default() -> Self {
    let boundary = ActorOutputBoundary::<i32>::new();
    let errors = Arc::new(AtomicUsize::new(0));
    let notifications = Arc::new(AtomicUsize::new(0));
    let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
    let mut stage = StageLogic::new(vec![], vec![]);
    stage.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    let registry = timers.clone();
    let (tx, rx) = mpsc::channel();
    stage.set_post_stop(move || {
      registry
        .stage_timers(0)
        .schedule_once(TimerKey::new(2), Duration::from_millis(10))
        .expect("the timer is scheduled");
      tx.send(registry.queued()).unwrap();
    });
    let shell = GraphInterpreterShell::with_interpreter(1, "timer", GraphInterpreter::new(vec![stage], vec![]))
      .with_timers(timers.clone());
    Self { boundary, errors, notifications, timers, post_stop_queued: rx, shell, seen: Observation::default() }
  }
}

impl ReplayDriver for DriverLifecycle {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    match action {
      | "Init" => {
        *self = Self::default();
        self.shell.init();
      },
      | "RequestZeroOnSubscribe" => {
        self.boundary.subscribe(Arc::new(ZeroRequestSubscriber { errors: self.errors.clone() })).expect("subscribe");
      },
      | "InstallHooks" => {
        let calls = self.notifications.clone();
        self
          .boundary
          .set_signal_hooks(Arc::new(|_| panic!("invalid demand")), Arc::new(move || _ = calls.fetch_add(1, SeqCst)));
      },
      | "PostStop" => {
        if pick::<bool>(step, "abort") {
          self.shell.try_abort(StreamError::from_message("abort"));
        } else {
          self.shell.complete();
        }
      },
      | "Shutdown" => {},
      | other => panic!("unexpected lifecycle action: {other}"),
    }
    let inside_hook = action == "PostStop";
    self.seen = Observation {
      cancelled: self.boundary.is_downstream_cancelled(),
      errors: self.errors.load(SeqCst),
      notifications: self.notifications.load(SeqCst),
      queued: if inside_hook {
        self.post_stop_queued.try_recv().expect("post_stop snapshot")
      } else {
        self.timers.queued()
      },
      aborted: self.shell.aborted_with().is_some(),
      stopped: !inside_hook && self.shell.is_completed(),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen)
  }
}

impl Driver for DriverLifecycle {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<DriverLifecycle> for Observation {
  fn from_driver(driver: &DriverLifecycle) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn driver_lifecycle_follows_the_runs() {
  replay_mbt(SPEC, RUNS, DriverLifecycle::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn driver_lifecycle_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, DriverLifecycle::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn driver_lifecycle_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, DriverLifecycle::default);
}

#[test]
fn driver_lifecycle_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, DriverLifecycle::default);
}
