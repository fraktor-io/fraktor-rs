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

//! Replays `typed_actor_ref_resolver_contract.qnt` on [`ActorRefResolver`], over the local provider and over
//! one that is reached at a host (#3757).

use std::{
  collections::BTreeSet,
  io,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Debug, LogEvent, LogLevel},
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  adapter::classic::ClassicActorRefOps,
  behavior::Behaviors,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{
  hosted_provider::hosted_system,
  walks::{Divergence, Recorder, Walks},
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_actor_ref_resolver_contract.qnt";
const MAIN: &str = "typed_actor_ref_resolver_contract";
const SEED: &str = "0x3757";
/// The number of walks that meet every case, and of those of a broken model.
const WALKS: [usize; 2] = [200, 50];
const STEPS: usize = 8;

const DESER_LOGGER: &str = "org.apache.pekko.actor.LocalActorRefProvider.Deserialization";
const HOST: &str = "127.0.0.1";
const OTHER_HOST: &str = "fraktor://sys2@127.0.0.2:2552/user/a#7";
const OTHER_SYSTEM: &str = "fraktor://sys2/user/a";

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Source {
  OwnActor,
  Ignored,
  ActorOfAnotherHost,
  ActorOfAnotherSystem,
  CelllessOfAnotherSystem,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Uid {
  #[serde(rename = "NoUid")]
  Absent,
  #[serde(rename = "CurrentUid")]
  Current,
  #[serde(rename = "FormerUid")]
  Former,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Text {
  OwnPath(Uid),
  IgnorePath,
  PathOfAnotherHost,
  PathOfAnotherSystem,
  NoPath,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Form {
  DefaultAddress,
  RootAddress,
  Untouched,
  Refused,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Reference {
  Ignore,
  Running,
  Remote,
  EmptyLocal,
  DeadLetters,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  #[serde(rename = "NoAnswer")]
  Nothing,
  WrittenAs(Form),
  ReadAs(Reference),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Observed {
  answer: Answer,
  logged: bool,
}

const NOTHING: Observed = Observed { answer: Answer::Nothing, logged: false };

struct World {
  system: ActorSystem<String>,
  other: ActorSystem<String>,
  foreign: ActorRef<String>,
  resolver: Arc<ActorRefResolver>,
  /// The default address of the provider, as text.
  address: String,
  running: ActorRef<String>,
  /// The uid of the actor that ran before `running`.
  former: Option<i32>,
  logged: Arc<AtomicUsize>,
}

impl World {
  fn start(hosted: bool) -> Self {
    let local = |name| ActorSystem::new(Behaviors::empty::<String>(), name, Arc::new(ChannelBoundary::new()));
    let (system, address) = if hosted {
      (hosted_system("sys1", HOST), "fraktor://sys1@127.0.0.1:2552")
    } else {
      (local("sys1"), "fraktor://sys1")
    };
    let other = local("sys2");
    let foreign = other.system_actor_of(Behaviors::empty::<String>(), "ref").expect("an actor starts");
    let running = system.system_actor_of(Behaviors::empty::<String>(), "ref").expect("an actor starts");
    let logged = Arc::<AtomicUsize>::default();
    let lines = Arc::clone(&logged);
    let stream = system.classic().event_stream();
    stream.set_log_level(LogLevel::Debug);
    let log = system.classic().downgrade().function_ref("log", move |_, message| {
      let event = message.downcast_ref::<Debug>().expect("a debug event");
      if event.message().is_some_and(|text| text.starts_with("Resolve (deserialization)")) {
        assert_eq!(event.logger_name(), Some(DESER_LOGGER));
        lines.fetch_add(1, Ordering::SeqCst);
      }
    });
    stream.subscribe(Some(log), EventClass::of::<Debug>());
    let resolver = ActorRefResolver::get(&system);
    Self { system, other, foreign, resolver, address: address.to_owned(), running, former: None, logged }
  }

  /// Stops the actor and starts another one under its name.
  fn replace_actor(&mut self) {
    let classic = self.running.classic_ref().expect("a kernel actor");
    self.system.classic().downgrade().stop(&classic);
    self.system.classic().downgrade().run_until_idle();
    self.former = Some(self.running.uid());
    self.running = self.system.system_actor_of(Behaviors::empty::<String>(), "ref").expect("the name is free");
  }

  fn write(&self, source: Source) -> Form {
    let path_of = |text| ActorPath::from_string(text).expect("a path");
    let reference = match source {
      | Source::OwnActor => self.running.clone(),
      | Source::Ignored => ActorRef::ignore(),
      | Source::ActorOfAnotherHost => ClassicActorRef::for_remote_path(path_of(OTHER_HOST)).to_typed(),
      | Source::ActorOfAnotherSystem => self.foreign.clone(),
      | Source::CelllessOfAnotherSystem => {
        self.other.classic().downgrade().function_ref("cellless", |_, _| {}).to_typed()
      },
    };
    let written = panic::catch_unwind(AssertUnwindSafe(|| self.resolver.to_serialization_format(&reference)));
    let Ok(text) = written else {
      return Form::Refused;
    };
    let uid = if reference.uid() == 0 { String::new() } else { format!("#{}", reference.uid()) };
    let below_root = format!("{}{uid}", reference.path().to_string_without_address());
    if text == format!("{}{below_root}", self.address) {
      Form::DefaultAddress
    } else if text == format!("{}{uid}", reference.path()) {
      Form::Untouched
    } else {
      assert_eq!(text, format!("fraktor://sys1{below_root}"), "the path and the uid of the reference");
      Form::RootAddress
    }
  }

  fn text(&self, text: Text) -> String {
    let own = format!("{}/system/ref", self.address);
    match text {
      | Text::OwnPath(Uid::Absent) => own,
      | Text::OwnPath(Uid::Current) => format!("{own}#{}", self.running.uid()),
      | Text::OwnPath(Uid::Former) => format!("{own}#{}", self.former.expect("an actor that ran before")),
      | Text::IgnorePath => ClassicActorRef::ignore().path().to_string(),
      | Text::PathOfAnotherHost => OTHER_HOST.to_owned(),
      | Text::PathOfAnotherSystem => OTHER_SYSTEM.to_owned(),
      | Text::NoPath => "dummy/path".to_owned(),
    }
  }

  fn read(&self, text: Text) -> Observed {
    self.logged.store(0, Ordering::SeqCst);
    let text = self.text(text);
    let read = self.resolver.resolve_actor_ref::<String>(&text);
    let logged = self.logged.load(Ordering::SeqCst);
    assert!(logged <= 1, "one line for a text: {logged}");
    let classic = read.classic_ref().expect("a kernel reference");
    let reference = if read == self.system.ignore_ref::<String>() {
      Reference::Ignore
    } else if read == self.running {
      Reference::Running
    } else if read == self.system.dead_letters::<String>() {
      Reference::DeadLetters
    } else if classic.is_local() {
      Reference::EmptyLocal
    } else {
      Reference::Remote
    };
    if matches!(reference, Reference::EmptyLocal | Reference::Remote) {
      let asked = ActorPath::from_string(&text).expect("a path");
      assert_eq!(read.path().elements(), asked.elements(), "the reference stands for its path");
    }
    Observed { answer: Answer::ReadAs(reference), logged: logged == 1 }
  }
}

/// The value a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

struct Resolving {
  world: Option<World>,
  last: Observed,
}

impl Resolving {
  fn world(&mut self) -> &mut World {
    self.world.as_mut().expect("a started system")
  }

  fn start(&mut self, hosted: bool) -> Observed {
    self.world = Some(World::start(hosted));
    NOTHING
  }

  fn write(&mut self, source: Source) -> Observed {
    Observed { answer: Answer::WrittenAs(self.world().write(source)), logged: false }
  }
}

impl ReplayDriver for Resolving {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.last = match step.action_taken() {
      | "init" => {
        self.world = None;
        NOTHING
      },
      | "startLocal" => self.start(false),
      | "startHosted" => self.start(true),
      | "replaceActor" => {
        self.world().replace_actor();
        NOTHING
      },
      | "write" => self.write(pick(step, "source")?),
      | "resolve" => self.world().read(pick(step, "text")?),
      | "mutantIgnoreIsDeadLetters" => self.world().read(Text::IgnorePath),
      | "mutantOtherHostIsDeadLetters" => self.world().read(Text::PathOfAnotherHost),
      | "mutantFormerActorIsDeadLetters" => self.world().read(Text::OwnPath(Uid::Former)),
      | "mutantInvalidPathIsSilent" => self.world().read(Text::NoPath),
      | "mutantIgnoreIsReaddressed" => self.write(Source::Ignored),
      | "mutantHostIsLost" => self.write(Source::OwnActor),
      | "mutantForeignCellIsWritten" => self.write(Source::ActorOfAnotherSystem),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.last)
  }
}

impl Driver for Resolving {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Resolving> for Observed {
  fn from_driver(driver: &Resolving) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays `samples` walks that take the steps of the action `step`.
fn replay(step: &str, samples: usize, mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(Resolving { world: None, last: NOTHING });
  let config = Config {
    test_name: format!("typed_actor_ref_resolver {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  walks.finish(if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  })
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", WALKS[0], mode);
  assert!(walks.divergences.is_empty(), "the resolver leaves the model at {:?}", walks.divergences);
  let expected = ["init", "replaceActor", "resolve", "startHosted", "startLocal", "write"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// The resolver parts from each broken action at its own step, and only in what it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (name, field) in [
    ("IgnoreIsDeadLetters", "answer"),
    ("OtherHostIsDeadLetters", "answer"),
    ("FormerActorIsDeadLetters", "answer"),
    ("InvalidPathIsSilent", "logged"),
    ("IgnoreIsReaddressed", "answer"),
    ("HostIsLost", "answer"),
    ("ForeignCellIsWritten", "answer"),
  ] {
    let action = format!("mutant{name}");
    let expected: BTreeSet<Divergence> = [(action.clone(), vec![field.to_owned()])].into();
    let found = replay(&format!("mutantStep{name}"), WALKS[1], mode).divergences;
    assert_eq!(found, expected, "`{action}` diverges only in `{field}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_actor_ref_resolver_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_actor_ref_resolver_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn typed_actor_ref_resolver_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_actor_ref_resolver_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
