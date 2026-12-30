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

//! Replays `context_execution_context.qnt` on an actor in a running system,
//! whose dispatchers have threads of their own.

use std::{
  collections::BTreeSet,
  io,
  sync::mpsc::{self, Receiver, Sender},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::DispatcherSelector,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/context_execution_context_contract.qnt";
const STEPS: usize = 6;
const SYSTEM: &str = "ContextExecutionContextReplay";
const OWN_DISPATCHER: &str = "own-dispatcher";
/// The spec's names of the dispatchers, and their ids.
const DISPATCHERS: [(&str, &str); 3] =
  [("default", DEFAULT_DISPATCHER_ID), ("blocking", DEFAULT_BLOCKING_IO_DISPATCHER_ID), ("own", OWN_DISPATCHER)];

/// How long to wait for a task that does not run. A replay without a
/// difference never waits this long.
fn patience() -> Duration {
  TestKitSettings::new().dilated(Duration::from_secs(3))
}

/// What a step shows: the dispatcher that ran the task, and the order of the
/// events.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  #[serde(rename = "ranOn")]
  ran_on: String,
  seen: Vec<String>,
}

impl Observed {
  fn nothing() -> Self {
    Self { ran_on: "none".to_owned(), seen: Vec::new() }
  }

  fn note(&mut self, event: Event) {
    let name = match event {
      | Event::Task(thread) => {
        self.ran_on = dispatcher_of(&thread);
        "task"
      },
      | Event::TurnEnds => "turn ends",
      | Event::Stopped => "stopped",
    };
    self.seen.push(name.to_owned());
  }
}

/// The spec's name of the dispatcher whose thread has the name `thread`.
fn dispatcher_of(thread: &str) -> String {
  let owner = DISPATCHERS.iter().find(|(_, id)| thread.starts_with(&format!("{SYSTEM}-{id}-")));
  owner.map_or(thread, |(name, _)| name).to_owned()
}

enum Event {
  /// A task ran on the thread of this name.
  Task(String),
  TurnEnds,
  Stopped,
}

/// What the actor does with a message.
enum Turn {
  /// It hands over a task.
  HandOver(Sender<Event>),
  /// It hands over a task, and stays in its turn until the task has run.
  WaitForTheTask(Sender<Event>),
  /// It hands over a task that waits for the latch, and stops.
  Stop(Sender<Event>, Receiver<()>),
}

fn show_task(events: &Sender<Event>) {
  let thread = thread::current().name().unwrap_or_default().to_owned();
  events.send(Event::Task(thread)).expect("the replay waits for the task");
}

fn actor() -> Behavior<Turn> {
  Behaviors::receive(|ctx: &mut dyn ActorContext<Turn>, turn| {
    let context = ctx.execution_context();
    match turn {
      | Turn::HandOver(events) => {
        context.execute(Box::new(move || show_task(&events))).expect("the executor takes the task");
        Behaviors::same()
      },
      | Turn::WaitForTheTask(events) => {
        let (ran, waits) = mpsc::channel::<()>();
        let shown = events.clone();
        context
          .execute(Box::new(move || {
            show_task(&shown);
            drop(ran);
          }))
          .expect("the executor takes the task");
        // The task drops its end of the channel when it has run.
        waits.recv_timeout(patience()).unwrap_or_default();
        events.send(Event::TurnEnds).expect("the replay waits for the turn");
        Behaviors::same()
      },
      | Turn::Stop(events, latch) => {
        context
          .execute(Box::new(move || {
            latch.recv_timeout(patience()).expect("the replay opens the latch");
            show_task(&events);
          }))
          .expect("the executor takes the task");
        Behaviors::stopped()
      },
    }
  })
}

struct ContextExecutionContext {
  kit: ActorTestKit,
  actor: Option<ActorRef<Turn>>,
  observed: Observed,
}

impl ContextExecutionContext {
  fn start() -> Self {
    let threads = || ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary has threads");
    let dispatchers = DISPATCHERS.iter().fold(Dispatchers::with_defaults(), |dispatchers, (_, id)| {
      dispatchers.with_executor(id, threads(), Throughput::new(5))
    });
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    Self { kit: ActorTestKit::with_setup(SYSTEM, setup), actor: None, observed: Observed::nothing() }
  }

  /// Notes the events of a step. They end when neither the turn nor a task has
  /// the other end of the channel.
  fn note(&mut self, events: &Receiver<Event>) {
    while let Ok(event) = events.recv_timeout(patience()) {
      self.observed.note(event);
    }
  }

  fn spawn(&mut self, dispatcher: &str) {
    let selector = match dispatcher {
      | "default" => DispatcherSelector::default_dispatcher(),
      | "blocking" => DispatcherSelector::blocking(),
      | _ => DispatcherSelector::from_config(OWN_DISPATCHER),
    };
    self.actor = Some(self.kit.spawn_with_props(actor(), selector));
  }

  fn turn(&mut self, turn: fn(Sender<Event>) -> Turn) -> io::Result<()> {
    let actor = self.actor.as_ref().ok_or_else(|| io::Error::other("an actor starts first"))?;
    let (sender, events) = mpsc::channel();
    actor.tell(turn(sender));
    self.note(&events);
    Ok(())
  }

  fn stop(&mut self) -> io::Result<()> {
    let actor = self.actor.take().ok_or_else(|| io::Error::other("an actor starts first"))?;
    let (sender, events) = mpsc::channel();
    let (latch, closed) = mpsc::channel();
    actor.tell(Turn::Stop(sender, closed));
    self.kit.create_test_probe::<()>().expect_terminated(&actor);
    self.observed.note(Event::Stopped);
    latch.send(()).map_err(io::Error::other)?;
    self.note(&events);
    Ok(())
  }
}

/// The dispatcher that a step picked.
fn picked_dispatcher(step: &dyn StepView) -> Result<String> {
  let value = step.nondet_pick("d").ok_or_else(|| io::Error::other("the step picks no dispatcher"))?;
  Ok(String::deserialize(value.clone())?)
}

impl ReplayDriver for ContextExecutionContext {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.observed = Observed::nothing();
    match step.action_taken() {
      | init if init.starts_with("init") => {
        if let Some(actor) = self.actor.take() {
          self.kit.stop(&actor);
        }
      },
      | "start" => self.spawn(&picked_dispatcher(step)?),
      | "handOver" => self.turn(Turn::HandOver)?,
      | "waitForTheTask" => self.turn(Turn::WaitForTheTask)?,
      | "stopBeforeTheTask" => self.stop()?,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextExecutionContext {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ContextExecutionContext> for Observed {
  fn from_driver(driver: &ContextExecutionContext) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ContextExecutionContext::start());
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config {
        test_name: format!("context_execution_context {init}"),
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
        test_name: format!("context_execution_context {init}"),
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
fn context_execution_context_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected = ["handOver", "init", "start", "stopBeforeTheTask", "waitForTheTask"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the actor, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_execution_context_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  // Every task of an actor that is not on the default dispatcher shows it.
  let system_context: &[Way] =
    &[("handOver", &["ranOn"]), ("waitForTheTask", &["ranOn"]), ("stopBeforeTheTask", &["ranOn"])];
  let after_the_turn: &[Way] = &[("waitForTheTask", &["seen"])];
  let go_with_the_actor: &[Way] = &[("stopBeforeTheTask", &["ranOn", "seen"])];
  let expected = [
    ("initSystemContext", system_context),
    ("initAfterTheTurn", after_the_turn),
    ("initGoWithTheActor", go_with_the_actor),
  ];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let all: BTreeSet<Divergence> = ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()))
      .collect();
    assert_eq!(found, all, "`{mutant}` parts from the actor where its broken rule shows");
  }
}
