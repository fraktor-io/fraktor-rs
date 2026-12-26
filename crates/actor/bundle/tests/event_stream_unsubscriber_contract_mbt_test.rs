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
//! `DebugSettings`. The counted thread pools implement the traits of `fraktor-actor-port`.
//!
//! The walks and the broken runs are replayed on two hosts. [`Host::ByHand`] runs
//! the system on the thread of the test. [`Host::Threads`] leaves the unsubscriber
//! to the threads of `pekko.actor.internal-dispatcher`, and the test only waits
//! until no mailbox run is left (#2876).
//!
//! `subs` is read by a probe event on each channel: a subscriber that still holds
//! the channel gets it, or it becomes a dead letter of a stopped one. `watched`
//! follows the `watching` and `unwatching` lines, which the unsubscriber publishes
//! in the turn in which it changes the watch.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  mem,
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::DebugSettings, ActorSystem},
    dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    logging::{Debug, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::{EventClass, EventStream},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

const SPEC: &str = "../kernel/specs/interface/event_stream_unsubscriber_contract.qnt";
const SEED: &str = "0x2446";
const SUBS: [&str; 2] = ["s1", "s2"];
const CHANNELS: [&str; 2] = ["chA", "chB"];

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

/// The mailbox runs that the thread pools of a system have taken.
#[derive(Default)]
struct RunCount {
  unfinished: usize,
  internal: usize,
}

#[derive(Clone, Default)]
struct Runs(Arc<(Mutex<RunCount>, Condvar)>);

impl Runs {
  /// Waits until no run is left. Whoever gives a pool a new run is the test or a
  /// run that has not finished, so the system is at rest then.
  fn wait_for_rest(&self) {
    let (count, changed) = &*self.0;
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(30));
    let count = count.lock().expect("runs");
    let (count, _) = changed.wait_timeout_while(count, limit, |count| count.unfinished > 0).expect("runs");
    assert_eq!(count.unfinished, 0, "mailbox runs still unfinished after {limit:?}");
  }

  /// How many runs the internal dispatcher has taken.
  fn internal(&self) -> usize {
    self.0 .0.lock().expect("runs").internal
  }
}

/// Ends the count of a run, also when the pool drops it or it panics.
struct Unfinished(Runs);

impl Drop for Unfinished {
  fn drop(&mut self) {
    let (count, changed) = &*self.0 .0;
    count.lock().expect("runs").unfinished -= 1;
    changed.notify_all();
  }
}

struct CountedPool {
  pool: Box<dyn DispatcherExecutor>,
  is_internal: bool,
  runs: Runs,
}

impl DispatcherExecutor for CountedPool {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    {
      let mut count = self.runs.0 .0.lock().expect("runs");
      count.unfinished += 1;
      count.internal += usize::from(self.is_internal);
    }
    let unfinished = Unfinished(self.runs.clone());
    self.pool.execute(Runnable::new(move || {
      let _unfinished = unfinished;
      task.run();
    }))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct CountedPools {
  pools: Arc<dyn DispatcherExecutorFactory>,
  is_internal: bool,
  runs: Runs,
}

impl CountedPools {
  fn counted(&self, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedPool { pool, is_internal: self.is_internal, runs: self.runs.clone() })
  }
}

impl DispatcherExecutorFactory for CountedPools {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.pools.create(name))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.counted(self.pools.create_with_settings(name, settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.pools.create_pinned(name))
  }
}

/// Who runs the mailboxes of a system.
#[derive(Clone, Copy, Debug)]
enum Host {
  /// The test, with `run_until_idle`.
  ByHand,
  /// The thread pools that `ChannelBoundary` gives the default and the internal dispatcher.
  Threads,
}

impl Host {
  /// Adds what the host needs to `setup`. The threads come with the count of their runs.
  fn prepare(self, boundary: &ChannelBoundary, setup: ActorSystemSetup) -> (ActorSystemSetup, Option<Runs>) {
    match self {
      | Self::ByHand => (setup, None),
      | Self::Threads => {
        let runs = Runs::default();
        let pools = [
          (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory()),
          (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory()),
        ];
        let dispatchers = pools.into_iter().fold(Dispatchers::with_defaults(), |all, (id, pools)| {
          let pools = pools.expect("the boundary has threads");
          let counted = CountedPools { pools, is_internal: id == INTERNAL_DISPATCHER_ID, runs: runs.clone() };
          all.with_executor(id, Arc::new(counted), Throughput::new(5))
        });
        (setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers), Some(runs))
      },
    }
  }
}

#[derive(Default)]
struct DebugCounts {
  watch_logs: BTreeMap<String, i64>,
  unwatch_logs: BTreeMap<String, i64>,
  unsub_all_logs: BTreeMap<String, i64>,
  not_using_logs: i64,
  watched: BTreeSet<String>,
}

impl DebugCounts {
  fn zero() -> Self {
    let zeros = || logs(0, 0);
    Self { watch_logs: zeros(), unwatch_logs: zeros(), unsub_all_logs: zeros(), ..Self::default() }
  }
}

/// Reads the debug lines about the subscribers and the events that a stopped one can no longer take.
struct DebugObserver {
  sub_paths: BTreeMap<String, String>,
  counts: Arc<Mutex<DebugCounts>>,
  delivered: Arc<Mutex<BTreeSet<String>>>,
}

impl DebugObserver {
  fn note_dead_letter(&self, dead_letter: &DeadLetter) {
    let message = dead_letter.message();
    if !message.is::<ChA>() && !message.is::<ChB>() {
      return;
    }
    let recipient = dead_letter.recipient().path().to_string();
    let found = self.sub_paths.iter().find(|(_, path)| **path == recipient);
    let (name, _) = found.expect("a channel event goes to a subscriber");
    self.delivered.lock().expect("delivered").insert(format!("stopped {name}"));
  }
}

impl Actor for DebugObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
      self.note_dead_letter(dead_letter);
    }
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
        counts.watched.insert(name.clone());
      } else if text.starts_with("unwatching ") && text.contains(path) {
        *counts.unwatch_logs.entry(name.clone()).or_insert(0) += 1;
        counts.watched.remove(name);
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
  subs: BTreeMap<String, BTreeSet<String>>,
  watched: BTreeSet<String>,
}

impl Observed {
  /// The state after `Start`: both subscribers live and hold no channel.
  fn start() -> Self {
    Self {
      alive: names(&SUBS),
      last_return: false,
      delivered: names(&[]),
      watch_logs: logs(0, 0),
      unwatch_logs: logs(0, 0),
      unsub_all_logs: logs(0, 0),
      not_using_logs: 0,
      subs: held_by_s1(&[]),
      watched: names(&[]),
    }
  }
}

fn names(of: &[&str]) -> BTreeSet<String> {
  of.iter().map(ToString::to_string).collect()
}

fn logs(s1: i64, s2: i64) -> BTreeMap<String, i64> {
  [("s1".to_owned(), s1), ("s2".to_owned(), s2)].into()
}

fn held_by_s1(channels: &[&str]) -> BTreeMap<String, BTreeSet<String>> {
  [("s1".to_owned(), names(channels)), ("s2".to_owned(), names(&[]))].into()
}

/// Where a trace first leaves its model.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  /// The place of the step in the trace. `Start` is 0.
  step: usize,
  action: String,
  model: Observed,
  seen: Observed,
}

#[derive(Clone, Debug, Default)]
struct Trace {
  inputs: Vec<String>,
  first_divergence: Option<Divergence>,
}

/// The replayed traces, in the order of the replay.
#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Vec<Trace>>>);

impl Trail {
  fn begin(&self, input: String) {
    let mut traces = self.0.borrow_mut();
    if input == "Start" {
      traces.push(Trace::default());
    }
    traces.last_mut().expect("a trace begins with `Start`").inputs.push(input);
  }

  fn compare(&self, model: &Observed, seen: &Observed) {
    let mut traces = self.0.borrow_mut();
    let trace = traces.last_mut().expect("a trace begins with `Start`");
    if trace.first_divergence.is_none() && model != seen {
      let step = trace.inputs.len() - 1;
      let action = trace.inputs[step].clone();
      trace.first_divergence = Some(Divergence { step, action, model: model.clone(), seen: seen.clone() });
    }
  }

  fn into_traces(self) -> Vec<Trace> {
    self.0.take()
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
  /// The runs of the threads. `None` when the test runs the system.
  runs: Option<Runs>,
  stream: EventStream,
  subs: BTreeMap<String, ActorRef>,
  other_unsubscriber: ActorRef,
  delivered: Arc<Mutex<BTreeSet<String>>>,
  counts: Arc<Mutex<DebugCounts>>,
  last_return: bool,
  last_delivered: BTreeSet<String>,
  /// The channels that each subscriber held after the last step.
  subs_held: BTreeMap<String, BTreeSet<String>>,
}

impl Scene {
  fn start(host: Host) -> Self {
    let setup = ActorSystemSetup::empty()
      .and(DebugSettings::defaults().with_event_stream(true))
      .and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let boundary = ChannelBoundary::new();
    let (setup, runs) = host.prepare(&boundary, setup);
    let mut system = ActorSystem::with_setup("UnsubscriberContractMbt", Arc::new(boundary), setup);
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
    let counts = Arc::new(Mutex::new(DebugCounts::zero()));
    let observer = system.actor_of(Props::new({
      let (counts, delivered) = (Arc::clone(&counts), Arc::clone(&delivered));
      move || DebugObserver {
        sub_paths: sub_paths.clone(),
        counts: Arc::clone(&counts),
        delivered: Arc::clone(&delivered),
      }
    }));
    stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>());
    stream.subscribe(Some(observer), EventClass::of::<DeadLetter>());
    let mut scene = Self {
      system,
      runs,
      stream,
      subs,
      other_unsubscriber,
      delivered,
      counts,
      last_return: false,
      last_delivered: BTreeSet::new(),
      subs_held: BTreeMap::new(),
    };
    scene.settle();
    // The setup of the scene is no step of the model.
    *scene.counts.lock().expect("counts") = DebugCounts::zero();
    scene.probe();
    scene
  }

  /// Returns when the system has nothing left to do.
  fn settle(&mut self) {
    match &self.runs {
      | Some(runs) => runs.wait_for_rest(),
      | None => self.system.run_until_idle(),
    }
  }

  /// Publishes on `ch` and returns who got the event. A stopped subscriber that is
  /// still in the table shows as `stopped <name>`.
  fn receivers(&mut self, ch: &str) -> BTreeSet<String> {
    match ch {
      | "chA" => self.stream.publish(ChA),
      | "chB" => self.stream.publish(ChB),
      | other => panic!("unexpected channel {other}"),
    }
    self.settle();
    mem::take(&mut *self.delivered.lock().expect("delivered"))
  }

  /// Reads which channels each subscriber holds.
  fn probe(&mut self) {
    let mut held: BTreeMap<_, _> = SUBS.into_iter().map(|sub| (sub.to_owned(), BTreeSet::new())).collect();
    for ch in CHANNELS {
      for receiver in self.receivers(ch) {
        let sub = receiver.strip_prefix("stopped ").unwrap_or(&receiver);
        held.get_mut(sub).expect("known subscriber").insert(ch.to_owned());
      }
    }
    self.subs_held = held;
  }

  fn internal_runs(&self) -> Option<usize> {
    self.runs.as_ref().map(Runs::internal)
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
    let before = self.internal_runs();
    self.last_return = self.stream.subscribe(Some(actor), Self::channel(ch));
    self.settle();
    if before.is_some() {
      assert!(self.internal_runs() > before, "the internal dispatcher runs the unsubscriber for `Register`");
    }
  }

  fn unsubscribe(&mut self, sub: &str, ch: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = self.stream.unsubscribe(Some(actor), Self::channel(ch));
    self.settle();
  }

  fn unsubscribe_all(&mut self, sub: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = false;
    self.stream.unsubscribe_all(Some(actor));
    self.settle();
  }

  fn stop(&mut self, sub: &str) {
    self.last_delivered.clear();
    let actor = self.subs.get(sub).expect("known subscriber").clone();
    self.last_return = false;
    self.system.stop(&actor);
    self.settle();
  }

  fn publish(&mut self, ch: &str) {
    self.last_return = false;
    self.last_delivered = self.receivers(ch);
  }

  fn init_second(&mut self) {
    self.last_delivered.clear();
    self.last_return = self.stream.init_unsubscriber(self.other_unsubscriber.clone());
    self.settle();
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
      subs: self.subs_held.clone(),
      watched: counts.watched.clone(),
    }
  }
}

impl Drop for Scene {
  /// Ends the threads of the system with the trace. A scene run by hand has none.
  fn drop(&mut self) {
    if self.runs.is_some() {
      let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(30));
      let end = self.system.terminate().try_await_result(limit);
      assert!(end.is_ok() || thread::panicking(), "the threaded system ends within {limit:?}");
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
  host: Host,
  scene: Option<Scene>,
  trail: Trail,
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.trail.begin(describe(step));
    match step.action_taken() {
      | "Start" => {
        self.scene = None;
        self.scene = Some(Scene::start(self.host));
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
    self.scene.as_mut().expect("started").probe();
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

fn follow_walks(host: Host, samples: usize, max_steps: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, trail: trail.clone() };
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

fn follow_runs(host: Host, runs: &str) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, trail: trail.clone() };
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

fn assert_follows_the_model(host: Host) {
  let traces = follow_walks(host, 80, 12).into_traces();
  assert_eq!(traces.len(), 80, "every walk is replayed");
  for trace in traces {
    assert_eq!(trace.first_divergence, None, "the system on {host:?} follows the model in {:?}", trace.inputs);
  }
}

/// A broken run of the model, and where the system leaves it.
struct Mutant {
  name: &'static str,
  inputs: &'static [&'static str],
  first_divergence: Divergence,
}

fn mutants() -> [Mutant; 4] {
  let at = |step, action: &str, model, seen| Divergence { step, action: action.to_owned(), model, seen };
  // `s1` has stopped, and the unsubscriber has or has not taken it out of the stream.
  let removed = Observed {
    alive: names(&["s2"]),
    watch_logs: logs(1, 0),
    unwatch_logs: logs(1, 0),
    unsub_all_logs: logs(1, 0),
    ..Observed::start()
  };
  let kept =
    Observed { alive: names(&["s2"]), watch_logs: logs(1, 0), subs: held_by_s1(&["chA"]), ..Observed::start() };
  let one_channel_left =
    Observed { last_return: true, watch_logs: logs(2, 0), subs: held_by_s1(&["chB"]), ..Observed::start() };
  [
    Mutant {
      name: "bugStoppedSubscriberNotRemovedTest",
      inputs: &["Start", "Subscribe s1 chA", "Stop s1"],
      first_divergence: at(2, "Stop s1", Observed { watched: names(&["s1"]), ..kept.clone() }, removed.clone()),
    },
    Mutant {
      name: "bugAlreadyTerminatedNotRemovedTest",
      inputs: &["Start", "Stop s1", "Subscribe s1 chA"],
      first_divergence: at(
        2,
        "Subscribe s1 chA",
        Observed { last_return: true, ..kept },
        Observed { last_return: true, ..removed },
      ),
    },
    Mutant {
      name: "bugDoubleInitAcceptedTest",
      inputs: &["Start", "InitSecond"],
      first_divergence: at(
        1,
        "InitSecond",
        Observed { last_return: true, ..Observed::start() },
        Observed { not_using_logs: 1, ..Observed::start() },
      ),
    },
    Mutant {
      name: "bugPartialUnsubscribeUnwatchesTest",
      inputs: &["Start", "Subscribe s1 chA", "Subscribe s1 chB", "Unsubscribe s1 chA"],
      first_divergence: at(
        3,
        "Unsubscribe s1 chA",
        Observed { unwatch_logs: logs(1, 0), ..one_channel_left.clone() },
        Observed { watched: names(&["s1"]), ..one_channel_left },
      ),
    },
  ]
}

/// A trace does not carry the name of its run, and `quint-connect` replays the runs in the order
/// of the file system, so the inputs of a trace tell which mutant it is.
fn assert_rejects_broken_runs(host: Host) {
  let traces = follow_runs(host, "bug.*Test").into_traces();
  let mutants = mutants();
  assert_eq!(traces.len(), mutants.len(), "one trace for each mutant: {traces:?}");
  for Mutant { name, inputs, first_divergence } in mutants {
    let trace = traces.iter().find(|trace| trace.inputs == inputs);
    let trace = trace.unwrap_or_else(|| panic!("no trace of `{name}` in {traces:?}"));
    assert_eq!(trace.first_divergence, Some(first_divergence), "where `{name}` leaves the system on {host:?}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_matches_quint_spec() {
  assert_follows_the_model(Host::ByHand);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_rejects_broken_runs() {
  assert_rejects_broken_runs(Host::ByHand);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_on_threads_matches_quint_spec() {
  assert_follows_the_model(Host::Threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_contract_on_threads_rejects_broken_runs() {
  assert_rejects_broken_runs(Host::Threads);
}
