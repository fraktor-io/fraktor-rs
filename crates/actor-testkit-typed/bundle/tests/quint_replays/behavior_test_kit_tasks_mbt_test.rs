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

//! Replays `behavior_test_kit_tasks.qnt` on the synchronous test kit.

use std::{
  collections::BTreeSet,
  io, mem,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "specs/interface/behavior_test_kit_tasks_contract.qnt";
const STEPS: usize = 8;

/// What a call shows: the tasks and the ends of turns in their order, and
/// whether it failed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  did: Vec<String>,
  threw: bool,
}

#[derive(Clone, Default)]
struct Record(Arc<Mutex<Vec<String>>>);

impl Record {
  fn note(&self, what: &str) {
    self.0.lock().expect("no panic holds the record").push(what.to_owned());
  }

  fn take(&self) -> Vec<String> {
    mem::take(&mut *self.0.lock().expect("no panic holds the record"))
  }

  /// A task that notes its name.
  fn task(&self, name: &'static str) -> Box<dyn FnOnce() + Send> {
    let record = self.clone();
    Box::new(move || record.note(name))
  }
}

#[derive(Clone, Copy)]
enum Input {
  Message,
  FailMessage,
  FailTask,
  SpawnChild,
  SpawnAdapter,
}

fn handle(record: &Record, ctx: &mut dyn ActorContext<Input>, input: Input) {
  let context = ctx.execution_context();
  match input {
    | Input::Message => {
      let (one, nested, same_context) = (record.task("one"), record.task("nested"), Arc::clone(&context));
      context
        .execute(Box::new(move || {
          one();
          same_context.execute(nested).expect("the executor takes the task");
        }))
        .expect("the executor takes the task");
      context.execute(record.task("two")).expect("the executor takes the task");
    },
    | Input::FailMessage => {
      context.execute(record.task("late")).expect("the executor takes the task");
      panic::resume_unwind(Box::new("the message fails"));
    },
    | Input::FailTask => {
      let boom = record.task("boom");
      context
        .execute(Box::new(move || {
          boom();
          panic::resume_unwind(Box::new("the task fails"));
        }))
        .expect("the executor takes the task");
      context.execute(record.task("late")).expect("the executor takes the task");
    },
    | Input::SpawnChild => {
      context.execute(record.task("parent")).expect("the executor takes the task");
      let record = record.clone();
      ctx.spawn_anonymous(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
        ctx.execution_context().execute(record.task("child")).expect("the executor takes the task");
        Behaviors::empty()
      }));
    },
    | Input::SpawnAdapter => {
      context.execute(record.task("parent")).expect("the executor takes the task");
      ctx.spawn_message_adapter(|(): ()| Input::Message);
    },
  }
}

fn behavior(record: Record) -> Behavior<Input> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<Input>| {
    ctx.execution_context().execute(record.task("start")).expect("the executor takes the task");
    record.note("turn");
    let (on_message, on_signal) = (record.clone(), record.clone());
    Behaviors::receive_with_signal(
      move |ctx, input| {
        handle(&on_message, ctx, input);
        on_message.note("turn");
        Behaviors::same()
      },
      move |ctx, signal| {
        if matches!(signal, Signal::PostStop) {
          on_signal.note("postStop");
        } else {
          ctx.execution_context().execute(on_signal.task("late")).expect("the executor takes the task");
          on_signal.note("turn");
        }
        Behaviors::same()
      },
    )
  })
}

#[derive(Default)]
struct BehaviorTestKitTasks {
  kit: Option<BehaviorTestKit<Input>>,
  record: Record,
  observed: Observed,
}

impl BehaviorTestKitTasks {
  fn call(&mut self, call: impl FnOnce(&mut BehaviorTestKit<Input>)) -> io::Result<()> {
    let kit = self.kit.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    let threw = panic::catch_unwind(AssertUnwindSafe(|| call(kit))).is_err();
    self.observed = Observed { did: self.record.take(), threw };
    Ok(())
  }
}

impl ReplayDriver for BehaviorTestKitTasks {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | init if init.starts_with("init") => {
        // The tasks of the last walk go with its kit.
        self.kit = None;
        self.kit = Some(BehaviorTestKit::new(behavior(self.record.clone())));
        self.observed = Observed { did: self.record.take(), threw: false };
      },
      | "message" | "messageBeforeItsTasks" => self.call(|kit| kit.run(Input::Message))?,
      | "signal" => self.call(|kit| kit.signal(&Signal::PreRestart))?,
      | "failMessage" => self.call(|kit| kit.run(Input::FailMessage))?,
      | "failTask" => self.call(|kit| kit.run(Input::FailTask))?,
      | "spawnChild" => self.call(|kit| kit.run(Input::SpawnChild))?,
      | "spawnAdapter" => self.call(|kit| kit.run(Input::SpawnAdapter))?,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for BehaviorTestKitTasks {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<BehaviorTestKitTasks> for Observed {
  fn from_driver(driver: &BehaviorTestKitTasks) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(BehaviorTestKitTasks::default());
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config {
        test_name: format!("behavior_test_kit_tasks {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_owned(),
        },
      }),
      recorder,
    )
  } else {
    run_test(
      recorder,
      Config {
        test_name: format!("behavior_test_kit_tasks {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_owned(),
        },
      },
    )
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn behavior_test_kit_tasks_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the kit diverges at {:?}", walks.divergences);
  let expected = ["failMessage", "failTask", "init", "message", "signal", "spawnAdapter", "spawnChild"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the kit, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn behavior_test_kit_tasks_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let on_message: &[Way] = &[("message", &["did"])];
  let on_children: &[Way] = &[("spawnAdapter", &["did"]), ("spawnChild", &["did"])];
  // A lost task shows in the next call that runs tasks.
  let on_tasks: &[Way] =
    &[("failTask", &["did"]), ("message", &["did"]), ("spawnAdapter", &["did"]), ("spawnChild", &["did"])];
  let expected: [(&str, &[Way]); 7] = [
    ("initInPlace", on_message),
    ("initNestedFirst", on_message),
    ("initWaitForTheNext", &[("messageBeforeItsTasks", &["did"])]),
    ("initAfterSignals", &[("signal", &["did"])]),
    ("initChildWaits", on_children),
    ("initSwallows", &[("failTask", &["did", "threw"])]),
    ("initForgetsTheRest", on_tasks),
  ];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let all: BTreeSet<Divergence> = ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()))
      .collect();
    assert_eq!(found, all, "`{mutant}` parts from the kit where its broken rule shows");
  }
}
