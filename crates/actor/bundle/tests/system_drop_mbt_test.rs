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

//! Replays `../kernel/specs/boundary/system_drop_boundary.qnt` on real systems, whose
//! owners drop them on plain threads, in tasks of real Tokio runtimes, in a `receive`,
//! while they unwind, and on the thread that Tokio's adaptor starts for a drop.
//!
//! The systems on `StdRuntimeSetup` are replayed with and without the feature `tokio`.
//! Without it no host knows a thread of a runtime, or one that may wait.
//!
//! Every compared value is read from the system.

mod support {
  mod replay_trail;
  mod replay_walks;
  mod spawner_boundary;
  mod system_drop;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
  use spawner_boundary::SpawnerBoundary;
  pub(super) use system_drop::{DroppedSystem, Home, Limit, Runner, Scene, Stopped, Subject, Threads, Workers};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{
  differences_after, walks, Compared, Differences, DroppedSystem, Fields, Home, Limit, Runner, Scene, Stopped, Subject,
  Threads, Trail, Workers,
};

const MODEL: (&str, &str, &str) =
  ("../kernel/specs/boundary/system_drop_boundary.qnt", "system_drop_boundary", "0x3601");
/// The random walks of the replay, and the steps of each.
const WALKS: (usize, usize) = (300, 5);
/// The same for each mutant.
const MUTANT_WALKS: (usize, usize) = (100, 5);

#[derive(Debug, Clone, Copy, Deserialize)]
struct Observed {
  returned: bool,
  stopped: Stopped,
  completed: bool,
  kept: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("returned", self.returned.to_string()),
      ("stopped", format!("{:?}", self.stopped)),
      ("completed", self.completed.to_string()),
      ("kept", self.kept.to_string()),
    ]
  }
}

type Scenes = BTreeSet<(Runner, Threads, Home, Workers)>;

struct SystemDropDriver {
  subject: Subject,
  system: Option<DroppedSystem>,
  trail: Rc<RefCell<Trail>>,
  dropped: Rc<RefCell<Scenes>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The scene of the mutant that a failed start leaves behind.
const IN_TASK: Scene = Scene {
  runner: Runner::Pool,
  threads: Threads::Starting,
  home: Home::InTask,
  workers: Workers::OneWorker,
  limit: Limit::NeverPasses,
};

impl SystemDropDriver {
  fn scene(step: &dyn StepView, limit: Limit) -> QuintResult<Scene> {
    Ok(Scene {
      runner: pick(step, "runner")?,
      threads: pick(step, "threads")?,
      home: pick(step, "home")?,
      workers: pick(step, "workers")?,
      limit,
    })
  }

  fn system(&mut self) -> &mut DroppedSystem {
    self.system.as_mut().expect("the walk has started a system")
  }

  fn drop_system(&mut self) {
    self.system().drop_system();
    let Scene { runner, threads, home, workers, .. } = self.system().scene();
    self.dropped.borrow_mut().insert((runner, threads, home, workers));
  }
}

impl ReplayDriver for SystemDropDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.system = None,
      | "start" | "startPooled" => {
        self.system = Some(DroppedSystem::start(self.subject, Self::scene(step, pick(step, "limit")?)?));
      },
      | "failStart" | "failStartPooled" => {
        let scene = Self::scene(step, Limit::NeverPasses)?;
        self.system = Some(DroppedSystem::fail_start(self.subject, scene, pick(step, "stage")?));
      },
      | "mutantFailedStartKeepsSystem" => {
        let scene = Scene { runner: pick(step, "runner")?, ..IN_TASK };
        self.system = Some(DroppedSystem::fail_start(self.subject, scene, pick(step, "stage")?));
      },
      | "hold" => self.system().hold(),
      | "failRoot" => self.system().fail_root(),
      | "letGo" => self.system().let_go(),
      | "rest" => {},
      | "dropSystem"
      | "mutantWaitInRuntime"
      | "mutantRefusedJobKeepsSystem"
      | "mutantStopInsideRuntime"
      | "mutantRootFailureCompletes" => self.drop_system(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SystemDropDriver {
  type State = Compared<Observed>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SystemDropDriver> for Compared<Observed> {
  fn from_driver(driver: &SystemDropDriver) -> QuintResult<Self> {
    let observed = driver.system.as_ref().map_or(
      Observed { returned: false, stopped: Stopped::AtWork, completed: false, kept: false },
      |system| Observed {
        returned: system.returned(),
        stopped: system.stopped(),
        completed: system.end().is_some_and(TerminationFuture::is_completed),
        kept: system.is_kept(),
      },
    );
    Ok(Self::observed(observed, &driver.trail))
  }
}

/// Replays walks that take the steps of the action `step`, and returns where they part
/// from the systems, with the scenes in which a system was dropped.
fn replay(mode: ReplayMode, subject: Subject, step: &str, size: (usize, usize)) -> (Differences, Scenes) {
  let (trail, dropped) = (Rc::default(), Rc::default());
  let driver = SystemDropDriver { subject, system: None, trail: Rc::clone(&trail), dropped: Rc::clone(&dropped) };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks(MODEL, step, size), driver),
    | ReplayMode::Live => run_test(driver, walks(MODEL, step, size)),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let dropped = dropped.borrow().clone();
  (differences, dropped)
}

/// The places of an owner that has no thread of its own for the drop.
const HOMES: [Home; 6] =
  [Home::PlainThread, Home::Unwinding, Home::InBlockOn, Home::InTask, Home::UnwindingTask, Home::InReceive];

#[cfg(feature = "tokio")]
fn matches_the_spec(mode: ReplayMode) {
  for subject in [Subject::Boundary, Subject::StdRuntime] {
    let (differences, dropped) = replay(mode, subject, "step", WALKS);
    assert_eq!(differences, Differences::new(), "the systems of {subject:?} follow the model");
    for runner in [Runner::Pool, Runner::Caller] {
      for home in HOMES.into_iter().chain([Home::OwnThread]) {
        for threads in [Threads::Starting, Threads::Refusing] {
          let of_scene = |workers| dropped.contains(&(runner, threads, home, workers));
          assert!(
            of_scene(Workers::OneWorker) || of_scene(Workers::TwoWorkers),
            "no walk drops a system of {runner:?} at {home:?} with threads that are {threads:?}"
          );
        }
        let on_runtime = |workers| dropped.iter().any(|scene| (scene.0, scene.2, scene.3) == (runner, home, workers));
        assert!(on_runtime(Workers::OneWorker) && on_runtime(Workers::TwoWorkers), "{runner:?} at {home:?}");
      }
    }
  }
}

fn std_runtime_matches_the_spec(mode: ReplayMode) {
  let (differences, dropped) = replay(mode, Subject::StdRuntime, "stepPooled", WALKS);
  assert_eq!(differences, Differences::new(), "the systems follow the model");
  for home in HOMES {
    for workers in [Workers::OneWorker, Workers::TwoWorkers] {
      let scene = (Runner::Pool, Threads::Starting, home, workers);
      assert!(dropped.contains(&scene), "no walk drops a system at {home:?} with {workers:?}");
    }
  }
}

fn rejects(mode: ReplayMode, subject: Subject, step: &str, mutant: &str, found: (&'static str, &str, &str)) {
  let (differences, _) = replay(mode, subject, &format!("{step}{mutant}"), MUTANT_WALKS);
  assert_eq!(differences, differences_after(&format!("mutant{mutant}"), &[found]), "walks with mutant{mutant}");
}

#[cfg(feature = "tokio")]
fn rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("WaitInRuntime", ("returned", "false", "true")),
    ("RefusedJobKeepsSystem", ("kept", "true", "false")),
    ("StopInsideRuntime", ("stopped", "InsideDrop", "AfterDrop")),
    ("RootFailureCompletes", ("completed", "true", "false")),
    ("FailedStartKeepsSystem", ("kept", "true", "false")),
  ];
  for (mutant, found) in mutants {
    rejects(mode, Subject::Boundary, "mutantStep", mutant, found);
  }
}

fn std_runtime_rejects_each_mutant(mode: ReplayMode) {
  let mutants =
    [("WaitInRuntime", ("returned", "false", "true")), ("RootFailureCompletes", ("completed", "true", "false"))];
  for (mutant, found) in mutants {
    rejects(mode, Subject::StdRuntime, "mutantStepPooled", mutant, found);
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[cfg(feature = "tokio")]
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[cfg(feature = "tokio")]
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[cfg(feature = "tokio")]
#[test]
fn system_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[cfg(feature = "tokio")]
#[test]
fn system_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn drop_on_the_std_runtime_matches_quint_spec() {
  std_runtime_matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn drop_on_the_std_runtime_rejects_each_mutant() {
  std_runtime_rejects_each_mutant(mode());
}

#[test]
fn drop_on_the_std_runtime_matches_the_cached_walks() {
  std_runtime_matches_the_spec(ReplayMode::Cache);
}

#[test]
fn drop_on_the_std_runtime_rejects_the_cached_mutants() {
  std_runtime_rejects_each_mutant(ReplayMode::Cache);
}

/// The walk of `waitingDropTest`, with an owner whose thread comes late to the drop. A
/// host starts that thread without a promise of when it runs (#3775).
#[cfg(feature = "tokio")]
#[test]
fn a_late_owner_is_seen_waiting_for_its_system() {
  for subject in [Subject::Boundary, Subject::StdRuntime] {
    for workers in [Workers::OneWorker, Workers::TwoWorkers] {
      let (runner, threads, limit) = (Runner::Pool, Threads::Starting, Limit::NeverPasses);
      let scene = Scene { runner, threads, home: Home::OwnThread, workers, limit };
      let mut system = DroppedSystem::start(subject, scene);
      system.hold();
      system.drop_system_late();
      let seen = |system: &DroppedSystem| {
        let completed = system.end().is_some_and(TerminationFuture::is_completed);
        (system.returned(), system.stopped(), completed, system.is_kept())
      };
      assert_eq!(seen(&system), (false, Stopped::AtWork, false, true), "{subject:?} with {workers:?} waits");
      system.let_go();
      assert_eq!(seen(&system), (true, Stopped::AfterDrop, true, false), "{subject:?} with {workers:?} has ended");
    }
  }
}
