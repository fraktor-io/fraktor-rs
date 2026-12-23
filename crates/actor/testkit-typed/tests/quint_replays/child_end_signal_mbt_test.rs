// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `child_end_signal.qnt` on a parent and its child in a running system.
//!
//! The parent watches the child in the turn that spawns it and reports the
//! signals it gets. The clock is manual: the backoff ends only in
//! `restartWorks` and `restartFails`.

use std::{
  collections::BTreeSet,
  io,
  result::Result as StdResult,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/child_end_signal.qnt";
const STEPS: usize = 6;
const BACKOFF: Duration = Duration::from_millis(100);

/// Fields of the spec's state that the parent shows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  heard: Vec<String>,
}

/// What the setup or a message makes the child do.
#[derive(Clone, Copy, Debug, Default)]
enum Outcome {
  #[default]
  Work,
  Stop,
  Fail,
  FailOtherwise,
}

impl Outcome {
  fn answer(self, works: impl FnOnce() -> Behavior<Self>) -> StdResult<Behavior<Self>, ActorError> {
    match self {
      | Self::Work => Ok(works()),
      | Self::Stop => Ok(Behaviors::stopped()),
      | Self::Fail => Err(ActorError::from(TestException::new("fails"))),
      | Self::FailOtherwise => Err(ActorError::custom("a failure the strategy does not name")),
    }
  }
}

#[derive(Default)]
struct Record {
  observed: Observed,
  /// What the next setup does.
  setup: Outcome,
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  fn child(&self, strategy: &str) -> Behavior<Outcome> {
    let record = self.clone();
    let child = Behaviors::try_setup(move |_ctx| {
      let outcome = record.lock().setup;
      outcome.answer(|| Behaviors::try_receive(|_ctx, outcome: Outcome| outcome.answer(Behaviors::same)))
    });
    let strategy: SupervisorStrategy = match strategy {
      | "initUnsupervised" => return child,
      | "initResume" => SupervisorStrategy::resume(),
      | "initRestart" => SupervisorStrategy::restart().with_limit(1, Duration::from_secs(60)).into(),
      | "initBackoff" => SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_max_restarts(1).into(),
      // `initStop` and the mutants, which are about this strategy.
      | _ => SupervisorStrategy::stop(),
    };
    child.on_failure::<TestException>(strategy)
  }

  /// Spawns and watches `child` on its first message, and hands every message
  /// on to it.
  fn parent(&self, child: Behavior<Outcome>) -> Behavior<Outcome> {
    let record = self.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<Outcome>, _first: Outcome| {
      let child = ctx.spawn(child.clone(), "child");
      ctx.watch(&child);
      let record = record.clone();
      Behaviors::receive_with_signal(
        move |_ctx, outcome: Outcome| {
          child.tell(outcome);
          Behaviors::same()
        },
        move |_ctx, signal: &Signal| {
          let name = match signal {
            | Signal::Terminated(_) => "Terminated",
            | Signal::ChildFailed(_) => "ChildFailed",
            | _ => return Behaviors::unhandled(),
          };
          record.lock().observed.heard.push(name.to_owned());
          Behaviors::same()
        },
      )
    })
  }
}

struct Run {
  _kit: ActorTestKit,
  time: ManualTime,
  parent: ActorRef<Outcome>,
  record: SharedRecord,
}

impl Run {
  fn start(strategy: &str) -> Self {
    let kit = ActorTestKit::with_setup("ChildEndReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = SharedRecord::default();
    let parent = kit.spawn(record.parent(record.child(strategy)));
    Self { _kit: kit, time, parent, record }
  }

  fn tell(&self, outcome: Outcome) {
    self.parent.tell(outcome);
    self.time.time_passes(Duration::ZERO);
  }

  fn start_child(&self, setup: Outcome) {
    self.record.lock().setup = setup;
    self.tell(Outcome::Work);
    // A backoff restart starts the child again with a setup that works.
    self.record.lock().setup = Outcome::Work;
  }

  fn restart_child(&self, setup: Outcome) {
    self.record.lock().setup = setup;
    self.time.time_passes(BACKOFF);
    self.time.time_passes(Duration::ZERO);
  }
}

#[derive(Default)]
struct ChildEnd(Option<Run>);

impl Driver for ChildEnd {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    if action.starts_with("init") {
      self.0 = Some(Run::start(action));
      return Ok(());
    }
    let run = self.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "startWorks" => run.start_child(Outcome::Work),
      | "startStops" => run.start_child(Outcome::Stop),
      | "startFails" => run.start_child(Outcome::Fail),
      | "startFailsOtherwise" => run.start_child(Outcome::FailOtherwise),
      | "stopItself" => run.tell(Outcome::Stop),
      | "failHandled" => run.tell(Outcome::Fail),
      | "failOtherwise" => run.tell(Outcome::FailOtherwise),
      | "restartWorks" => run.restart_child(Outcome::Work),
      | "restartFails" => run.restart_child(Outcome::Fail),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }
}

impl State<ChildEnd> for Observed {
  fn from_driver(driver: &ChildEnd) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    let record = run.record.lock();
    Ok(record.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ChildEnd::default());
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = run_test(recorder, Config { test_name: format!("child_end_signal {init}"), gen_config });
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_end_signal_matches_quint_spec() {
  // The actions that every strategy takes, and those of the restarts.
  let common = ["startWorks", "startStops", "startFails", "startFailsOtherwise", "stopItself", "failHandled"];
  for init in ["initUnsupervised", "initStop", "initResume", "initRestart", "initBackoff"] {
    let walks = replay(init);
    assert!(walks.divergences.is_empty(), "`{init}`: the parent diverges at {:?}", walks.divergences);
    let mut expected = BTreeSet::from(common.map(str::to_owned));
    expected.extend([init.to_owned(), "failOtherwise".to_owned()]);
    if init == "initBackoff" {
      expected.extend(["restartWorks".to_owned(), "restartFails".to_owned()]);
    }
    assert_eq!(walks.actions, expected, "`{init}`: the walks take every action");
  }
}

/// Each broken rule must part from the parent, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_end_signal_rejects_each_mutant() {
  let way = |action: &str| -> Divergence { (action.to_owned(), vec!["heard".to_owned()]) };
  // The model sends `ChildFailed` for the failed start that `stop` handled.
  assert_eq!(replay("initStartThrows").divergences, BTreeSet::from([way("startFails")]), "`initStartThrows`");
  // The model sends `Terminated` for the failures.
  let silent = ["startFailsOtherwise", "failHandled", "failOtherwise"].map(way);
  assert_eq!(replay("initFailureIsSilent").divergences, BTreeSet::from(silent), "`initFailureIsSilent`");
}
