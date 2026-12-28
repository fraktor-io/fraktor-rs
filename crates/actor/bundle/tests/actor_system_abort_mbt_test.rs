// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/actor_system_abort_contract.qnt` on a real actor system, whose
//! coordinated shutdown has a task that waits for the test.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::io;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const FIRST_PHASE: &str = "before-service-unbind";
/// Longer than any test, so that no phase times out.
const PHASE_TIMEOUT: Duration = Duration::from_secs(3600);

/// The task of the shutdown.
#[derive(Default)]
struct Task {
  started: bool,
  may_end: bool,
  waker: Option<Waker>,
}

struct Scene {
  system: ActorSystem,
  task: Arc<Mutex<Task>>,
}

impl Scene {
  fn start(run_by_actor_system_terminate: bool) -> Self {
    let mut config =
      CoordinatedShutdownConfig { run_by_actor_system_terminate, ..CoordinatedShutdownConfig::default() };
    config.phases.get_mut(FIRST_PHASE).expect("a phase of the reference").timeout = Some(PHASE_TIMEOUT);
    let settings = CoordinatedShutdownSettings::try_from(config).expect("the settings do not contradict each other");
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("ActorSystemAbortMbt", Arc::new(ChannelBoundary::new()), setup);
    let task = Arc::new(Mutex::new(Task::default()));
    let held = Arc::clone(&task);
    let wait = move || {
      held.lock().unwrap().started = true;
      poll_fn(move |context| {
        let mut task = held.lock().unwrap();
        if task.may_end {
          return Poll::Ready(Ok(()));
        }
        task.waker = Some(context.waker().clone());
        Poll::Pending
      })
    };
    CoordinatedShutdown::get(&system).add_task(FIRST_PHASE, "clean-up", wait).expect("the phase is known");
    system.run_until_idle();
    Self { system, task }
  }

  fn finish_task(&self) {
    let waker = {
      let mut task = self.task.lock().unwrap();
      task.may_end = true;
      task.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.finish_task();
    self.system.downgrade().abort();
    self.system.run_until_idle();
  }
}

/// What a user can see, as the model's `Seen` names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  cleans_up: bool,
  ended: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("cleansUp", self.cleans_up.to_string()), ("ended", self.ended.to_string())]
  }
}

#[derive(Default)]
struct AbortDriver {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

impl ReplayDriver for AbortDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The system gets the calls of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.actions.borrow_mut().insert(action.to_string());
    if action == "init" {
      let run_by_terminate =
        step.nondet_pick("runByTerminate").ok_or_else(|| io::Error::other("a walk picks its setting"))?;
      self.scene = Some(Scene::start(bool::deserialize(run_by_terminate.clone())?));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match action {
      | "terminate" => drop(scene.system.terminate()),
      | "abort" | "mutantAbortRunsShutdown" | "mutantAbortWaitsForShutdown" => scene.system.downgrade().abort(),
      | "abortThenTerminate" | "mutantTerminateForgetsAbort" => {
        let system = scene.system.downgrade();
        system.abort();
        drop(system.terminate());
        drop(scene.system.terminate());
      },
      | "finishTask" => scene.finish_task(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    scene.system.run_until_idle();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    let cleans_up = scene.task.lock().unwrap().started;
    let ended = scene.system.when_terminated().is_completed();
    Ok(Compared::observed(Seen { cleans_up, ended }, &self.trail))
  }
}

impl Driver for AbortDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AbortDriver> for Compared<Seen> {
  fn from_driver(driver: &AbortDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str) -> (BTreeSet<String>, Differences) {
  let driver = AbortDriver::default();
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let config = Config {
    test_name: format!("actor_system_abort {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/actor_system_abort_contract.qnt".to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(60),
      max_steps: Some(6),
      seed: "0x459".to_string(),
    },
  };
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("actor_system_abort_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => run_test(driver, config),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (actions.take(), differences)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_abort_ends_the_system_without_its_coordinated_shutdown_mbt() {
  let (actions, differences) = replay("step");
  assert_eq!(differences, Differences::new(), "the system leaves the model");
  let every_action = ["init", "terminate", "abort", "abortThenTerminate", "finishTask"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_abort_rejects_each_mutant() {
  let (_, differences) = replay("mutantAbortRunsShutdownStep");
  let found = [("cleansUp", "true", "false"), ("ended", "false", "true")];
  assert_eq!(differences, differences_after("mutantAbortRunsShutdown", &found));

  let (_, differences) = replay("mutantAbortWaitsForShutdownStep");
  assert_eq!(differences, differences_after("mutantAbortWaitsForShutdown", &[("ended", "false", "true")]));

  let (_, differences) = replay("mutantTerminateForgetsAbortStep");
  assert_eq!(differences, differences_after("mutantTerminateForgetsAbort", &[("cleansUp", "true", "false")]));
}
