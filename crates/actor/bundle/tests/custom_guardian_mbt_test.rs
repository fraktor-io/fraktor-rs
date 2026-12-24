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

//! Replays the walks of `specs/custom_guardian.qnt` on systems created with
//! `ActorSystem::with_guardian` (#734).
//!
//! One host is driven by hand. The other host has two threads and is never driven
//! by hand, so the system ends only if somebody starts each piece of the work.
//!
//! After an input the replay waits until the actors show that it has been carried
//! out, and then it compares.
//!
//! The negative controls replay the broken steps of the model. Each expected
//! difference names the input that it follows and the fields that it is in.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::LoggingSettings, termination::TerminationFuture, ActorSystem},
    error::ActorCreationError,
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "specs/custom_guardian.qnt";
const SEED: &str = "0x734";

const USER_WAYS: [&str; 4] = ["stopGuardian", "poisonGuardian", "failGuardian", "terminate"];

/// How long the threads get to show what an input leads to.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// What the actors note about themselves.
#[derive(Default)]
struct Facts {
  started: usize,
  told: usize,
  children: Vec<&'static str>,
  stops: Vec<&'static str>,
}

#[derive(Default)]
struct Notes {
  facts: Mutex<Facts>,
  changed: Condvar,
}

impl Notes {
  fn note(&self, change: impl FnOnce(&mut Facts)) {
    change(&mut self.facts.lock().expect("facts"));
    self.changed.notify_all();
  }

  fn wait_for(&self, seen: impl Fn(&Facts) -> bool) -> bool {
    let facts = self.facts.lock().expect("facts");
    let waited = self.changed.wait_timeout_while(facts, limit(), |facts| !seen(facts)).expect("facts");
    !waited.1.timed_out()
  }
}

/// A child of the guardian or the actor of `/system`.
struct Leaf {
  name: &'static str,
  notes: Arc<Notes>,
}

impl Leaf {
  fn props(name: &'static str, notes: &Arc<Notes>) -> Props {
    let notes = Arc::clone(notes);
    Props::new(move || Self { name, notes: Arc::clone(&notes) })
  }
}

impl Actor for Leaf {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.stops.push(self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

enum Order {
  Note,
  Stop,
  Fail,
}

struct Guardian {
  child: bool,
  notes: Arc<Notes>,
}

impl Actor for Guardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if self.child {
      context.actor_of(Leaf::props("child", &self.notes), "child").expect("a free name");
      self.notes.note(|facts| facts.children.push("child"));
    }
    self.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.stops.push("guardian"));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Note) => self.notes.note(|facts| facts.told += 1),
      | Some(Order::Stop) => context.stop(&context.self_ref()),
      | Some(Order::Fail) => return Err(ActorError::message("the guardian fails")),
      | None => {},
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug)]
enum Host {
  ByHand,
  Threads,
}

impl Host {
  fn setup(self) -> ActorSystemSetup {
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(silent);
    match self {
      | Self::ByHand => setup,
      | Self::Threads => {
        let threads = ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
        let dispatchers =
          Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(threads), Throughput::new(5));
        setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
      },
    }
  }
}

/// What the replay compares, as `State` in the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  guardian: String,
  children: BTreeMap<String, String>,
  service: String,
  ended: bool,
  outcome: String,
  stops: Vec<String>,
  refused: usize,
  accepted: usize,
  told: usize,
}

impl Observed {
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let fields = [
      ("guardian", self.guardian == other.guardian),
      ("children", self.children == other.children),
      ("service", self.service == other.service),
      ("ended", self.ended == other.ended),
      ("outcome", self.outcome == other.outcome),
      ("stops", self.stops == other.stops),
      ("refused", self.refused == other.refused),
      ("accepted", self.accepted == other.accepted),
      ("told", self.told == other.told),
    ];
    fields.into_iter().filter_map(|(field, agrees)| (!agrees).then_some(field)).collect()
  }
}

/// The system of one walk.
struct Scene {
  host: Host,
  system: ActorSystem,
  end: TerminationFuture,
  notes: Arc<Notes>,
  service: bool,
  refused: usize,
  accepted: usize,
  /// Whether the threads have not shown in time what an input leads to.
  overdue: bool,
}

impl Scene {
  fn start(host: Host, child: bool, service: bool) -> Self {
    let notes = Arc::new(Notes::default());
    let guardian = {
      let notes = Arc::clone(&notes);
      Props::new(move || Guardian { child, notes: Arc::clone(&notes) })
    };
    let mut system =
      ActorSystem::with_guardian("customGuardian", Arc::new(ChannelBoundary::new()), host.setup(), guardian);
    if service {
      system.system_actor_of(Leaf::props("service", &notes), "service").expect("a free name");
    }
    let end = system.when_terminated();
    let mut scene = Self { host, system, end, notes, service, refused: 0, accepted: 0, overdue: false };
    scene.settle(|facts| facts.started == 1 + usize::from(child) + usize::from(service));
    scene
  }

  /// Lets the system work until the actors have noted what `seen` looks for.
  fn settle(&mut self, seen: impl Fn(&Facts) -> bool) {
    match self.host {
      | Host::ByHand => self.system.run_until_idle(),
      | Host::Threads => self.overdue |= !self.notes.wait_for(seen),
    }
  }

  fn settle_end(&mut self) {
    match self.host {
      | Host::ByHand => self.system.run_until_idle(),
      | Host::Threads => self.overdue |= self.end.try_await_result(limit()).is_err() && !self.end.is_completed(),
    }
  }

  fn create_outside(&mut self) {
    match self.system.try_actor_of(Props::empty(), None) {
      | Err(ActorCreationError::UnsupportedOperation(_)) => self.refused += 1,
      | Err(other) => panic!("an outside creation is refused as unsupported: {other:?}"),
      | Ok(_) => self.accepted += 1,
    }
  }

  fn tell_guardian(&mut self) {
    let told = self.notes.facts.lock().expect("facts").told;
    self.system.guardian().tell(Order::Note, self.system.dead_letters());
    self.settle(|facts| facts.told > told);
  }

  fn end(&mut self, way: &str) {
    let nobody = self.system.dead_letters();
    let guardian = self.system.guardian();
    match way {
      | "terminate" => drop(self.system.terminate()),
      | "stopGuardian" => guardian.tell(Order::Stop, nobody),
      | "poisonGuardian" => guardian.tell(PoisonPill, nobody),
      | "failGuardian" => guardian.tell(Order::Fail, nobody),
      | other => panic!("the model has another way to end: {other}"),
    }
    self.settle_end();
  }

  fn observe(&self) -> Observed {
    let facts = self.notes.facts.lock().expect("facts");
    let life = |name: &str| if facts.stops.contains(&name) { "stopped" } else { "running" }.to_owned();
    Observed {
      guardian: life("guardian"),
      children: facts.children.iter().map(|child| ((*child).to_owned(), life(child))).collect(),
      service: if self.service { life("service") } else { "none".to_owned() },
      ended: self.system.is_terminated(),
      outcome: match self.end.result() {
        | None => "",
        | Some(Ok(_)) => "ok",
        | Some(Err(_)) => "failed",
      }
      .to_owned(),
      stops: facts
        .stops
        .iter()
        .map(|stop| if facts.children.contains(stop) { "children" } else { stop }.to_owned())
        .collect(),
      refused: self.refused,
      accepted: self.accepted,
      told: facts.told,
    }
  }
}

impl Drop for Scene {
  /// Ends the system of a walk that has not done so.
  fn drop(&mut self) {
    self.system.terminate();
    if !self.overdue {
      self.settle_end();
    }
  }
}

/// Where the walks and the system differ. `quint-connect` reads the walks in the
/// order of the file system and stops at the first error, so a difference is
/// noted here and the replay goes on with the next walk.
#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Steps>>);

#[derive(Debug, Default)]
struct Steps {
  /// Each input, with the start of its walk.
  inputs: BTreeSet<String>,
  current: String,
  /// Whether the rest of the walk says nothing more.
  is_over: bool,
  /// Whether the threads were too slow once, so that no further walk is replayed.
  gave_up: bool,
  /// The first difference of each walk: the input, the fields, and an example.
  differences: BTreeMap<(String, Vec<&'static str>), String>,
}

impl Trail {
  fn compare(&self, model: &Observed, system: &Observed) {
    let mut steps = self.0.borrow_mut();
    let fields = model.differing_fields(system);
    if !fields.is_empty() {
      let place = (steps.current.clone(), fields);
      steps.differences.entry(place).or_insert_with(|| format!("model {model:?}, system {system:?}"));
      steps.is_over = true;
    }
  }

  fn differences(&self) -> BTreeSet<(String, Vec<&'static str>)> {
    self.0.borrow().differences.keys().cloned().collect()
  }

  /// Fails when the threads were too slow once: no walk was replayed after that.
  fn assert_replayed_to_the_end(&self) {
    let steps = self.0.borrow();
    assert!(!steps.gave_up, "the threads were too slow at {}, and no walk was replayed after it", steps.current);
  }
}

/// A state of the model, or what the replay sees with the trail to note it in.
#[derive(Debug)]
struct Compared {
  observed: Option<Observed>,
  trail: Option<Trail>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(|observed| Self { observed: Some(observed), trail: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, system) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(seen), Some(trail)) = (&model.observed, &system.observed, &system.trail) {
      trail.compare(model, seen);
    }
    true
  }
}

struct Replay {
  host: Host,
  scene: Option<Scene>,
  start: String,
  trail: Trail,
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken));
  T::deserialize(value.clone()).expect("a value of the model")
}

impl Replay {
  fn start(&mut self, child: bool, service: bool) {
    self.start = format!("child {child}, service {service}");
    // The system of the walk before ends first.
    self.scene = None;
    self.scene = Some(Scene::start(self.host, child, service));
  }

  /// Notes the input and returns whether the walk is still to be followed.
  fn follows(&self, input: &str) -> bool {
    let mut steps = self.trail.0.borrow_mut();
    steps.is_over = steps.gave_up || (steps.is_over && input != "Start");
    if steps.is_over {
      return false;
    }
    steps.inputs.insert(format!("{}: {input}", self.start));
    steps.current = input.to_owned();
    true
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    DriverConfig { state: &["now"], nondet: &["input"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let input = match step.action_taken.as_str() {
      | "End" => format!("End {}", pick::<String>(step, "way")),
      | other => other.to_owned(),
    };
    if !self.follows(&input) {
      return Ok(());
    }
    if step.action_taken == "Start" {
      self.start(pick(step, "child"), pick(step, "service"));
    }
    let scene = self.scene.as_mut().expect("a walk begins with its start");
    match step.action_taken.as_str() {
      | "Start" | "Idle" => {},
      | "CreateOutside" => scene.create_outside(),
      | "TellGuardian" => scene.tell_guardian(),
      | "End" => scene.end(&pick::<String>(step, "way")),
      | other => panic!("the model has another input: {other}"),
    }
    self.trail.0.borrow_mut().gave_up = scene.overdue;
    Ok(())
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let is_over = replay.trail.0.borrow().is_over;
    let observed = replay.scene.as_ref().filter(|_| !is_over).map(Scene::observe);
    Ok(Self { observed, trail: Some(replay.trail.clone()) })
  }
}

/// Follows `samples` walks of at most `max_steps` steps.
fn follow_walks(host: Host, init: &str, step: &str, samples: usize, max_steps: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, start: String::new(), trail: trail.clone() };
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: Some(step.to_owned()),
    max_samples: Some(samples),
    max_steps: Some(max_steps),
    seed: SEED.to_owned(),
  };
  let config = Config { test_name: format!("custom_guardian {step} ({host:?})"), gen_config };
  run_test(replay, config).unwrap_or_else(|error| panic!("{step} was not replayed to its end: {error:#}"));
  trail
}

/// Everything that can happen to a system before its end, from every start.
fn every_input() -> BTreeSet<String> {
  let ends = USER_WAYS.into_iter().map(|way| format!("End {way}"));
  let inputs: Vec<String> = ["CreateOutside", "TellGuardian"].into_iter().map(str::to_owned).chain(ends).collect();
  let starts = [(true, true), (true, false), (false, true), (false, false)];
  let from = |(child, service)| inputs.iter().map(move |input| format!("child {child}, service {service}: {input}"));
  starts.into_iter().flat_map(from).collect()
}

fn assert_walks_agree(trail: &Trail, expected: &BTreeSet<String>) {
  let steps = trail.0.borrow();
  assert!(steps.differences.is_empty(), "the system leaves the model: {:#?}", steps.differences);
  trail.assert_replayed_to_the_end();
  let missing: Vec<_> = expected.difference(&steps.inputs).collect();
  assert!(missing.is_empty(), "no walk has these inputs: {missing:?}");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_when_driven_by_hand() {
  assert_walks_agree(&follow_walks(Host::ByHand, "init", "step", 400, 8), &every_input());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_on_threads_that_nobody_drives() {
  assert_walks_agree(&follow_walks(Host::Threads, "init", "step", 400, 8), &every_input());
}

/// Every broken step, with the fields in which the system leaves it.
fn differences_of_the_broken_steps() -> BTreeSet<(String, Vec<&'static str>)> {
  let ends = |fields: &[&'static str]| -> Vec<(String, Vec<&'static str>)> {
    USER_WAYS.iter().map(|way| (format!("End {way}"), fields.to_vec())).collect()
  };
  [
    vec![("CreateOutside".to_owned(), vec!["refused", "accepted"])],
    // The system goes on without its guardian.
    ends(&["service", "ended", "outcome", "stops"]),
    // The post stops are in the wrong order.
    ends(&["stops"]),
    // The end is a failure.
    ends(&["outcome"]),
  ]
  .concat()
  .into_iter()
  .collect()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_step_differs_at_its_input_when_driven_by_hand() {
  let trail = follow_walks(Host::ByHand, "initComplete", "brokenStep", 500, 1);
  assert_eq!(trail.differences(), differences_of_the_broken_steps());
  trail.assert_replayed_to_the_end();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_step_differs_at_its_input_on_threads() {
  let trail = follow_walks(Host::Threads, "initComplete", "brokenStep", 500, 1);
  assert_eq!(trail.differences(), differences_of_the_broken_steps());
  trail.assert_replayed_to_the_end();
}
