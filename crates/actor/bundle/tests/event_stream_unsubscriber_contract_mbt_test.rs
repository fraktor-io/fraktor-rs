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

//! External public-API MBT replay of `../kernel/specs/interface/event_stream_unsubscriber_contract.qnt` (#2446).
//!
//! Uses only public APIs of `fraktor-actor` and `fraktor-actor-kernel`:
//! `ActorSystem`, `EventStream`, `EventClass`, `Props`, `Actor`, `Debug`, and
//! `DebugSettings`.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
  result,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::DebugSettings, ActorSystem},
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    logging::{Debug, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::{EventClass, EventStream},
  message::Message,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

const SPEC: &str = "../kernel/specs/interface/event_stream_unsubscriber_contract.qnt";
const SEED: &str = "0x2446";
const SUBS: [&str; 2] = ["s1", "s2"];

#[derive(Clone, Copy, Debug)]
struct ChA;

#[derive(Clone, Copy, Debug)]
struct ChB;

struct SubscriberActor {
  name: &'static str,
  delivered: Arc<Mutex<BTreeSet<String>>>,
}

impl Actor for SubscriberActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<ChA>() || message.is::<ChB>() {
      self.delivered.lock().expect("delivered").insert(self.name.to_owned());
    }
    Ok(())
  }
}

#[derive(Default)]
struct DebugCounts {
  watch_logs: BTreeMap<String, i64>,
  unwatch_logs: BTreeMap<String, i64>,
  unsub_all_logs: BTreeMap<String, i64>,
  not_using_logs: i64,
}

struct DebugObserver {
  sub_paths: BTreeMap<String, String>,
  counts: Arc<Mutex<DebugCounts>>,
}

impl Actor for DebugObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(debug) = message.downcast_ref::<Debug>() else {
      return Ok(());
    };
    let Some(text) = debug.message() else {
      return Ok(());
    };
    let mut counts = self.counts.lock().expect("counts");
    if text.starts_with("not using unsubscriber ") {
      counts.not_using_logs += 1;
      return Ok(());
    }
    for (name, path) in &self.sub_paths {
      if text.starts_with("watching ") && text.contains(path) {
        *counts.watch_logs.entry(name.clone()).or_insert(0) += 1;
      } else if text.starts_with("unwatching ") && text.contains(path) {
        *counts.unwatch_logs.entry(name.clone()).or_insert(0) += 1;
      } else if text.starts_with("unsubscribing ") && text.ends_with(" from all channels") && text.contains(path) {
        *counts.unsub_all_logs.entry(name.clone()).or_insert(0) += 1;
      }
    }
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  alive: BTreeSet<String>,
  last_return: bool,
  delivered: BTreeSet<String>,
  watch_logs: BTreeMap<String, i64>,
  unwatch_logs: BTreeMap<String, i64>,
  unsub_all_logs: BTreeMap<String, i64>,
  not_using_logs: i64,
}

impl Observed {
  fn diff_summary(&self, other: &Self) -> String {
    let mut parts = Vec::new();
    if self.alive != other.alive {
      parts.push(format!("alive={:?}", other.alive));
    }
    if self.last_return != other.last_return {
      parts.push(format!("lastReturn={}", other.last_return));
    }
    if self.delivered != other.delivered {
      parts.push(format!("delivered={:?}", other.delivered));
    }
    if self.watch_logs != other.watch_logs {
      parts.push(format!("watchLogs={:?}", other.watch_logs));
    }
    if self.unwatch_logs != other.unwatch_logs {
      parts.push(format!("unwatchLogs={:?}", other.unwatch_logs));
    }
    if self.unsub_all_logs != other.unsub_all_logs {
      parts.push(format!("unsubAllLogs={:?}", other.unsub_all_logs));
    }
    if self.not_using_logs != other.not_using_logs {
      parts.push(format!("notUsingLogs={}", other.not_using_logs));
    }
    parts.join(" ")
  }
}

type Difference = (String, String);

#[derive(Debug, Default)]
struct TrailInner {
  current: String,
  differences: BTreeSet<Difference>,
}

#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<TrailInner>>);

impl Trail {
  fn compare(&self, model: &Observed, seen: &Observed) {
    if model != seen {
      let mut inner = self.0.borrow_mut();
      let input = inner.current.clone();
      inner.differences.insert((input, model.diff_summary(seen)));
    }
  }

  fn assert_differences(&self, expected: &BTreeSet<Difference>) {
    let actual = self.0.borrow().differences.clone();
    assert_eq!(actual, *expected, "observed divergences did not match expected set");
  }
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observed")]
struct Compared {
  observed: Option<Observed>,
  trail: Option<Trail>,
}

impl From<Observed> for Compared {
  fn from(observed: Observed) -> Self {
    Self { observed: Some(observed), trail: None }
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    if let (Some(model), Some(seen), Some(trail)) = (&self.observed, &other.observed, &other.trail) {
      trail.compare(model, seen);
    }
    true
  }
}

struct Scene {
  system: ActorSystem,
  stream: EventStream,
  subs: BTreeMap<String, ActorRef>,
  other_unsubscriber: ActorRef,
  delivered: Arc<Mutex<BTreeSet<String>>>,
  counts: Arc<Mutex<DebugCounts>>,
  last_return: bool,
  last_delivered: BTreeSet<String>,
}

impl Scene {
  fn start() -> Self {
    let setup = ActorSystemSetup::empty()
      .and(DebugSettings::defaults().with_event_stream(true))
      .and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let mut system = ActorSystem::with_setup("UnsubscriberContractMbt", Arc::new(ChannelBoundary::new()), setup);
    let stream = system.event_stream();
    let delivered = Arc::new(Mutex::new(BTreeSet::new()));
    let mut subs = BTreeMap::new();
    let mut sub_paths = BTreeMap::new();
    for name in SUBS {
      let sink = Arc::clone(&delivered);
      let actor = system.actor_of(Props::new(move || SubscriberActor { name, delivered: Arc::clone(&sink) }));
      sub_paths.insert(name.to_owned(), actor.path().to_string());
      subs.insert(name.to_owned(), actor);
    }
    let other_unsubscriber = system.actor_of(Props::empty());
    let counts = Arc::new(Mutex::new(DebugCounts {
      watch_logs: SUBS.into_iter().map(|s| (s.to_owned(), 0)).collect(),
      unwatch_logs: SUBS.into_iter().map(|s| (s.to_owned(), 0)).collect(),
      unsub_all_logs: SUBS.into_iter().map(|s| (s.to_owned(), 0)).collect(),
      not_using_logs: 0,
    }));
    let observer = system.actor_of(Props::new({
      let sub_paths = sub_paths.clone();
      let counts = Arc::clone(&counts);
      move || DebugObserver { sub_paths: sub_paths.clone(), counts: Arc::clone(&counts) }
    }));
    stream.subscribe(Some(observer), EventClass::of::<Debug>());
    system.run_until_idle();
    // Clear counts produced during setup before the trace steps start.
    {
      let mut guard = counts.lock().expect("counts");
      for value in guard.watch_logs.values_mut() {
        *value = 0;
      }
      for value in guard.unwatch_logs.values_mut() {
        *value = 0;
      }
      for value in guard.unsub_all_logs.values_mut() {
        *value = 0;
      }
      guard.not_using_logs = 0;
    }
    Self {
      system,
      stream,
      subs,
      other_unsubscriber,
      delivered,
      counts,
      last_return: false,
      last_delivered: BTreeSet::new(),
    }
  }

  fn channel(ch: &str) -> EventClass {
    match ch {
      | "chA" => EventClass::of::<ChA>(),
      | "chB" => EventClass::of::<ChB>(),
      | other => panic!("unexpected channel {other}"),
    }
  }

  fn subscribe(&mut self, sub: &str, ch: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = self.stream.subscribe(Some(actor), Self::channel(ch));
    self.system.run_until_idle();
  }

  fn unsubscribe(&mut self, sub: &str, ch: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = self.stream.unsubscribe(Some(actor), Self::channel(ch));
    self.system.run_until_idle();
  }

  fn unsubscribe_all(&mut self, sub: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = false;
    self.stream.unsubscribe_all(Some(actor));
    self.system.run_until_idle();
  }

  fn stop(&mut self, sub: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = false;
    self.system.stop(&actor);
    self.system.run_until_idle();
  }

  fn publish(&mut self, ch: &str) {
    self.last_return = false;
    self.delivered.lock().expect("delivered").clear();
    match ch {
      | "chA" => self.stream.publish(ChA),
      | "chB" => self.stream.publish(ChB),
      | other => panic!("unexpected channel {other}"),
    }
    self.system.run_until_idle();
    self.last_delivered = self.delivered.lock().expect("delivered").clone();
  }

  fn init_second(&mut self) {
    self.last_delivered.clear();
    self.last_return = self.stream.init_unsubscriber(self.other_unsubscriber.clone());
    self.system.run_until_idle();
  }

  fn observe(&self) -> Observed {
    let alive = self
      .subs
      .iter()
      .filter(|(_, actor)| !self.system.is_actor_terminated(actor))
      .map(|(name, _)| name.clone())
      .collect();
    let counts = self.counts.lock().expect("counts");
    Observed {
      alive,
      last_return: self.last_return,
      delivered: self.last_delivered.clone(),
      watch_logs: counts.watch_logs.clone(),
      unwatch_logs: counts.unwatch_logs.clone(),
      unsub_all_logs: counts.unsub_all_logs.clone(),
      not_using_logs: counts.not_using_logs,
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("model value")
}

fn describe(step: &dyn StepView) -> String {
  match step.action_taken() {
    | "Subscribe" | "Unsubscribe" => {
      format!("{} {} {}", step.action_taken(), pick::<String>(step, "sub"), pick::<String>(step, "ch"))
    },
    | "UnsubscribeAll" | "Stop" => format!("{} {}", step.action_taken(), pick::<String>(step, "sub")),
    | "Publish" => format!("{} {}", step.action_taken(), pick::<String>(step, "ch")),
    | other => other.to_owned(),
  }
}

struct Replay {
  scene: Option<Scene>,
  trail: Trail,
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.trail.0.borrow_mut().current = describe(step);
    match step.action_taken() {
      | "Start" => {
        self.scene = None;
        self.scene = Some(Scene::start());
      },
      | "Subscribe" => {
        self.scene.as_mut().expect("started").subscribe(&pick::<String>(step, "sub"), &pick::<String>(step, "ch"));
      },
      | "Unsubscribe" => {
        self.scene.as_mut().expect("started").unsubscribe(&pick::<String>(step, "sub"), &pick::<String>(step, "ch"));
      },
      | "UnsubscribeAll" => {
        self.scene.as_mut().expect("started").unsubscribe_all(&pick::<String>(step, "sub"));
      },
      | "Stop" => {
        self.scene.as_mut().expect("started").stop(&pick::<String>(step, "sub"));
      },
      | "Publish" => {
        self.scene.as_mut().expect("started").publish(&pick::<String>(step, "ch"));
      },
      | "InitSecond" => {
        self.scene.as_mut().expect("started").init_second();
      },
      | other => panic!("unexpected contract input: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(Self { observed: replay.scene.as_ref().map(Scene::observe), trail: Some(replay.trail.clone()) })
  }
}

fn follow_walks(samples: usize, max_steps: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone() };
  let config = Config {
    test_name: "event_stream_unsubscriber_contract".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: None,
      step: None,
      max_samples: Some(samples),
      max_steps: Some(max_steps),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("contract walks failed: {error:#}"));
  trail
}

fn follow_runs(runs: &str) -> Trail {
  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone() };
  let config = Config {
    test_name: format!("event_stream_unsubscriber_contract {runs}"),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: None,
      test: runs.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("contract runs `{runs}` failed: {error:#}"));
  trail
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_matches_quint_spec() {
  follow_walks(80, 12).assert_differences(&BTreeSet::new());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_rejects_broken_runs() {
  let expected: BTreeSet<Difference> = [
    ("Stop s1".to_owned(), "unwatchLogs={\"s1\": 1, \"s2\": 0} unsubAllLogs={\"s1\": 1, \"s2\": 0}".to_owned()),
    (
      "Subscribe s1 chA".to_owned(),
      "unwatchLogs={\"s1\": 1, \"s2\": 0} unsubAllLogs={\"s1\": 1, \"s2\": 0}".to_owned(),
    ),
    ("InitSecond".to_owned(), "lastReturn=false notUsingLogs=1".to_owned()),
    ("Unsubscribe s1 chA".to_owned(), "unwatchLogs={\"s1\": 0, \"s2\": 0}".to_owned()),
  ]
  .into();
  follow_runs("bug.*Test").assert_differences(&expected);
}
