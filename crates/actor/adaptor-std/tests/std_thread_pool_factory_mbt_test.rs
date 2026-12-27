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

//! 1:1 `quint-connect` model-based tests that replay
//! `specs/interface/std_thread_pool_factory_contract.qnt` on the real factories and on the pools they
//! make, with negative controls that name what is wrong with the pools of each
//! broken model (#1212, #2399).
//!
//! The replay hands each pool more tasks than it has threads, and holds them until
//! the pool has all of them. Up to its core a pool starts a thread for each task,
//! so the names of the threads that ran them tell its size. A fork-join executor
//! wakes its threads in its own time, so the replay also waits until they have
//! begun. Then it watches whether the idle threads end.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io,
  num::NonZeroUsize,
  panic::{self, catch_unwind, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Sender},
    Arc, Once, RwLock,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolConfig, ThreadPoolExecutorFactory};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutor, DispatcherExecutorFactory, Runnable,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/interface/std_thread_pool_factory_contract.qnt";
const SEED: &str = "0x2399";
const STEPS: usize = 6;
/// How long the threads of a pool get to run the tasks and to end.
const LIMIT: Duration = Duration::from_secs(5);
/// The longest keep-alive time that is over while the replay watches, `SHORT` in
/// the model.
const SHORT: Duration = Duration::from_millis(1);
/// The most threads that the settings of the model give a pool.
const LARGEST: usize = 4;
/// The size that the settings of a `fork-join-executor` ask for.
const PARALLELISM: usize = 2;

/// The value of a key, or that a section does not have it.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Unset,
  Off,
  On,
  At(u64),
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Origin {
  New,
  WithConfig,
  BlockingIo,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Maker {
  Unnamed,
  Named,
  NamedOther,
  ForkJoin,
}

/// The value that the model picked as `name` in this step.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step has no pick `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// What the last call returned.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Made {
  refused: bool,
  capacity: usize,
  threads_end: bool,
}

/// What the replay sees of a factory and of its last pool.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
struct Observed {
  threads: usize,
  made: Made,
}

enum Event {
  Began,
  Ran(String),
  ThreadEnded,
}

struct EndNotice(Sender<Event>);

impl Drop for EndNotice {
  fn drop(&mut self) {
    self.0.send(Event::ThreadEnded).unwrap_or(());
  }
}

thread_local! {
  static END_NOTICE: RefCell<Option<EndNotice>> = const { RefCell::new(None) };
}

/// What the threads of a pool have reported.
#[derive(Debug, Default)]
struct Reports {
  began: usize,
  ran: usize,
  threads: BTreeSet<String>,
  ended: usize,
}

impl Reports {
  fn note(&mut self, event: Event) {
    match event {
      | Event::Began => self.began += 1,
      | Event::Ran(thread) => {
        self.ran += 1;
        self.threads.insert(thread);
      },
      | Event::ThreadEnded => self.ended += 1,
    }
  }
}

/// Runs `tasks` tasks on a new pool and tells what its threads did. The tasks go
/// on when `at_once` of them have begun. `ends` says whether to wait for the end of
/// the threads or to watch that they stay.
fn watch(pool: &dyn DispatcherExecutor, tasks: usize, at_once: usize, ends: bool) -> Result<Made> {
  let (sender, events) = channel();
  let gate = Arc::new(RwLock::new(()));
  let closed = gate.write().map_err(|_| io::Error::other("nobody else has the gate"))?;
  for _ in 0..tasks {
    let (gate, sender) = (Arc::clone(&gate), sender.clone());
    let task = move || {
      sender.send(Event::Began).unwrap_or(());
      drop(gate.read());
      END_NOTICE.with(|notice| {
        notice.borrow_mut().get_or_insert_with(|| EndNotice(sender.clone()));
      });
      sender.send(Event::Ran(thread::current().name().unwrap_or_default().to_owned())).unwrap_or(());
    };
    pool.execute(Runnable::new(task)).map_err(|refused| io::Error::other(refused.to_string()))?;
  }
  let limit = Instant::now() + dilated(LIMIT);
  let mut reports = Reports::default();
  let mut note_until = |done: &dyn Fn(&Reports) -> bool| -> Result {
    while !done(&reports) {
      let event = events.recv_timeout(limit.saturating_duration_since(Instant::now()));
      reports.note(event.map_err(|_| io::Error::other(format!("the threads are not done in time: {reports:?}")))?);
    }
    Ok(())
  };
  note_until(&|reports| reports.began >= at_once)?;
  if at_once > 0 {
    // A thread too many would begin now.
    thread::sleep(dilated(SHORT * 3));
  }
  drop(closed);
  note_until(&|reports| reports.ran == tasks && (!ends || reports.ended == reports.threads.len()))?;
  if !ends {
    thread::sleep(dilated(SHORT * 3));
    events.try_iter().for_each(|event| reports.note(event));
  }
  Ok(Made { refused: false, capacity: reports.threads.len(), threads_end: reports.ended > 0 })
}

/// The keys about the life of the threads that the step picked with this prefix.
fn life_keys(step: &dyn StepView, prefix: &str) -> Result<ExecutorSettings> {
  let mut section = ExecutorSettings::empty();
  if let Value::At(micros) = pick(step, &format!("{prefix}KeepAlive"))? {
    section = section.with_keep_alive_time(Duration::from_micros(micros));
  }
  section.allow_core_timeout = match pick(step, &format!("{prefix}CoreTimeout"))? {
    | Value::On => Some(true),
    | Value::Off => Some(false),
    | Value::Unset | Value::At(_) => None,
  };
  Ok(section)
}

/// The section of a dispatcher whose keys the step picked with this prefix.
fn section(step: &dyn StepView, prefix: &str) -> Result<ExecutorSettings> {
  let mut section = life_keys(step, prefix)?;
  section.fixed_pool_size = match pick(step, &format!("{prefix}Fixed"))? {
    | Value::At(threads) => Some(FixedPoolSize::Threads(usize::try_from(threads)?)),
    | Value::Off => Some(FixedPoolSize::Off),
    | Value::Unset | Value::On => None,
  };
  if let Value::At(threads) = pick(step, &format!("{prefix}Core"))? {
    // The same bounds, so that the processors of this machine do not matter.
    let threads = usize::try_from(threads)?;
    section = section.with_core_pool_size_min(threads).with_core_pool_size_max(threads);
  }
  if let Value::At(threads) = pick(step, &format!("{prefix}MaxPool"))? {
    // The same bounds, so that the processors of this machine do not matter.
    let threads = usize::try_from(threads)?;
    section = section.with_max_pool_size_min(threads).with_max_pool_size_max(threads);
  }
  Ok(section)
}

/// What decides whether the replay waits for the end of the threads.
#[derive(Clone, Copy, Debug)]
struct Life {
  core: usize,
  keep_alive: Duration,
  core_timeout: bool,
}

impl Life {
  const fn of(threads: usize) -> Self {
    Self { core: threads, keep_alive: Duration::from_secs(60), core_timeout: true }
  }

  fn with_settings(self, settings: &ExecutorSettings) -> Self {
    Self {
      core: settings.resolve_core_pool_size(|_, _, max| max).unwrap_or(self.core),
      keep_alive: settings.keep_alive_time.unwrap_or(self.keep_alive),
      core_timeout: settings.allow_core_timeout.unwrap_or(self.core_timeout),
    }
  }

  fn ends(self) -> bool {
    self.keep_alive <= SHORT && (self.core_timeout || self.core == 0)
  }
}

struct Replay {
  factory: ThreadPoolExecutorFactory,
  life: Life,
  observed: Observed,
}

impl Replay {
  fn new(step: &dyn StepView) -> Result<Self> {
    let core: usize = pick(step, "core")?;
    let (factory, life) = match pick(step, "origin")? {
      | Origin::New => (ThreadPoolExecutorFactory::new(NonZeroUsize::try_from(core)?), Life::of(core)),
      | Origin::BlockingIo => (ThreadPoolExecutorFactory::default_blocking_io_dispatcher(), Life::of(16)),
      | Origin::WithConfig => {
        let max_pool: usize = pick(step, "maxPool")?;
        let keep_alive = Duration::from_micros(pick(step, "keepAlive")?);
        let life = Life { core, keep_alive, core_timeout: pick(step, "coreTimeout")? };
        let config = ThreadPoolConfig::new(core)
          .with_max_pool_size(max_pool)
          .with_keep_alive_time(keep_alive)
          .with_allow_core_timeout(life.core_timeout);
        (ThreadPoolExecutorFactory::with_config(config), life)
      },
    };
    Ok(Self { factory, life, observed: Observed { threads: factory.threads().get(), made: Made::default() } })
  }

  /// Makes a pool and watches it.
  fn make(&mut self, at_once: usize, ends: bool, make: impl FnOnce() -> Box<dyn DispatcherExecutor>) -> Result {
    let tasks = self.factory.threads().get().max(LARGEST) + 1;
    self.observed.made = match catch_unwind(AssertUnwindSafe(make)) {
      | Ok(pool) => watch(&*pool, tasks, at_once, ends)?,
      | Err(_) => Made { refused: true, ..Made::default() },
    };
    Ok(())
  }

  fn make_with_settings(&mut self, maker: Maker, settings: ExecutorSettings) -> Result {
    let named = settings.with_executor(ExecutorKind::ThreadPool);
    let own: Box<dyn DispatcherExecutorFactory> = Box::new(self.factory);
    let (factory, settings, life) = match maker {
      | Maker::Unnamed => (own, settings, self.life.with_settings(&settings)),
      | Maker::Named => (own, named, self.life.with_settings(&named)),
      | Maker::NamedOther => {
        let other = settings.with_executor(ExecutorKind::ForkJoin);
        let size = other.with_parallelism_min(PARALLELISM).with_parallelism_max(PARALLELISM);
        (own, size, Life::of(PARALLELISM))
      },
      | Maker::ForkJoin => {
        let fork_join = ForkJoinExecutorFactory::new(NonZeroUsize::try_from(3)?);
        (Box::new(fork_join) as Box<dyn DispatcherExecutorFactory>, named, Life::of(3).with_settings(&named))
      },
    };
    let at_once = if maker == Maker::NamedOther { PARALLELISM } else { 0 };
    self.make(at_once, life.ends(), || factory.create_with_settings("mbt-factory", &settings))
  }

  fn apply(&mut self, step: &dyn StepView) -> Result {
    let factory = self.factory;
    match step.action_taken() {
      | "init" | "initBroken" => Ok(()),
      | "create" => self.make(0, self.life.ends(), || factory.create("mbt-factory")),
      | "createPinned" => self.make(0, false, || factory.create_pinned("mbt-factory")),
      | "createWithLife" => self.make_with_settings(Maker::Unnamed, life_keys(step, "own")?),
      | "createWithSettings" => {
        let settings = section(step, "own")?.with_fallback(section(step, "fallback")?);
        self.make_with_settings(pick(step, "maker")?, settings)
      },
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }
}

/// A pool of the model that differs from the real one.
#[derive(Debug)]
struct Divergence {
  /// The broken mode of the model, or nothing.
  mode: String,
  model: Observed,
  real: Observed,
}

impl Divergence {
  /// Names what is wrong in the model.
  fn difference(&self) -> &'static str {
    let Observed { threads, made: Made { refused, capacity, threads_end } } = self.model;
    let real = self.real;
    if threads != real.threads {
      "the factory tells another size"
    } else if refused != real.made.refused {
      if refused {
        "a pool is refused without a reason"
      } else {
        "a pool is made that has to be refused"
      }
    } else if capacity != real.made.capacity {
      if capacity < real.made.capacity {
        "the pool has too few threads"
      } else {
        "the pool has too many threads"
      }
    } else if threads_end {
      "a thread ends that has to stay"
    } else {
      "a thread stays that has to end"
    }
  }
}

/// What the walks of one replay have shown.
#[derive(Debug, Default)]
struct Shown {
  walks: usize,
  mode: String,
  /// The actions that made a pool, and those that were refused.
  calls: BTreeSet<(String, bool)>,
  found: Vec<Divergence>,
}

/// A value of a variant type of the model that carries nothing.
#[derive(Deserialize)]
struct Named {
  tag: String,
}

/// The state of the model, or that of the real factory with the list of what the
/// two differ in.
#[derive(Debug)]
enum Side {
  Model(Observed),
  Real(Observed, Rc<RefCell<Shown>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Side {
  /// Notes a difference and lets the replay go on, because no pool depends on the
  /// one before it.
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, shown)) = (self, other) else { return false };
    let mut shown = shown.borrow_mut();
    if model != real {
      let mode = shown.mode.clone();
      shown.found.push(Divergence { mode, model: *model, real: *real });
    }
    true
  }
}

struct FactoryDriver {
  replay: Option<Replay>,
  shown: Rc<RefCell<Shown>>,
}

impl State<FactoryDriver> for Side {
  fn from_driver(driver: &FactoryDriver) -> Result<Self> {
    let observed = driver.replay.as_ref().map(|replay| replay.observed).unwrap_or_default();
    Ok(Self::Real(observed, Rc::clone(&driver.shown)))
  }
}

impl ReplayDriver for FactoryDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      let mut shown = self.shown.borrow_mut();
      shown.walks += 1;
      shown.mode = pick(step, "mode").map_or_else(|_| String::new(), |Named { tag }| tag);
      self.replay = Some(Replay::new(step)?);
    }
    let replay = self.replay.as_mut().ok_or_else(|| io::Error::other("the walk has no factory"))?;
    replay.apply(step)?;
    let refused = replay.observed.made.refused;
    self.shown.borrow_mut().calls.insert((step.action_taken().to_owned(), refused));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FactoryDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Leaves the refusals that the walks ask for out of the output.
fn hide_refusals() {
  static HIDE: Once = Once::new();
  HIDE.call_once(|| {
    let print = panic::take_hook();
    panic::set_hook(Box::new(move |panic| {
      if !panic.location().is_some_and(|place| place.file().ends_with("thread_pool_config.rs")) {
        print(panic);
      }
    }));
  });
}

/// Replays `samples` walks of the model that `init` starts.
fn replay(init: &str, samples: usize) -> Shown {
  hide_refusals();
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let shown = Rc::new(RefCell::new(Shown::default()));
  let driver = FactoryDriver { replay: None, shown: Rc::clone(&shown) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("std_thread_pool_factory".to_owned()),
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let cache_mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache;
  let expected_walks = if cache_mode {
    ItfRunner::verified_trace_count_for_config(env!("CARGO_MANIFEST_DIR"), &config)
      .unwrap_or_else(|error| panic!("{init}: failed to verify cached trace count: {error:#}"))
  } else {
    samples
  };
  let ran = if cache_mode {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  ran.unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  let shown = shown.take();
  assert_eq!(shown.walks, expected_walks, "{init}: quint left walks out");
  shown
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_factory_matches_quint_spec() {
  let shown = replay("init", 1000);
  assert!(shown.found.is_empty(), "the factory left the model: {:#?}", shown.found.first());
  let calls: Vec<_> = shown.calls.iter().map(|(call, refused)| (call.as_str(), *refused)).collect();
  let expected = [
    ("create", false),
    ("create", true),
    ("createPinned", false),
    ("createWithLife", false),
    ("createWithLife", true),
    ("createWithSettings", false),
    ("createWithSettings", true),
    ("init", false),
  ];
  assert_eq!(calls, expected);
}

/// What is wrong with the pools of each broken model.
const MUTANTS: &[(&str, &[&str])] = &[
  ("BlockingIoEight", &["the factory tells another size"]),
  ("BoundsGoFirst", &["the pool has too few threads"]),
  (
    "CoreTimeoutIgnored",
    &[
      "a pool is refused without a reason",
      "a thread ends that has to stay",
      "a pool is made that has to be refused",
      "a thread stays that has to end",
    ],
  ),
  (
    "CreateOneThread",
    &["the pool has too few threads", "a thread stays that has to end", "a pool is made that has to be refused"],
  ),
  (
    "FallbackGoesFirst",
    &[
      "a pool is made that has to be refused",
      "the pool has too many threads",
      "a thread ends that has to stay",
      "a thread stays that has to end",
      "the pool has too few threads",
      "a pool is refused without a reason",
    ],
  ),
  ("MicrosKept", &["a pool is made that has to be refused"]),
  ("NameIgnored", &["a thread ends that has to stay", "a pool is refused without a reason"]),
  ("OffIsUnset", &["the pool has too many threads", "a pool is made that has to be refused"]),
  (
    "OtherKeysRead",
    &[
      "a pool is refused without a reason",
      "a thread ends that has to stay",
      "a thread stays that has to end",
      "the pool has too few threads",
      "the pool has too many threads",
      "a pool is made that has to be refused",
    ],
  ),
  ("PinnedKeepsThreads", &["the pool has too many threads"]),
  ("PinnedThreadEnds", &["a thread ends that has to stay"]),
  (
    "SettingsIgnored",
    &[
      "a pool is made that has to be refused",
      "the pool has too many threads",
      "the pool has too few threads",
      "a pool is refused without a reason",
      "a thread stays that has to end",
      "a thread ends that has to stay",
    ],
  ),
  (
    "SizeNotInherited",
    &["the pool has too few threads", "a thread stays that has to end", "a pool is made that has to be refused"],
  ),
  ("ThreadsOffByOne", &["the factory tells another size"]),
  (
    "TimeIgnored",
    &[
      "a thread stays that has to end",
      "a pool is made that has to be refused",
      "a pool is refused without a reason",
      "a thread ends that has to stay",
    ],
  ),
  ("ZeroIsOff", &["a pool is made that has to be refused"]),
  ("ZeroMaxPoolTaken", &["a pool is made that has to be refused"]),
  ("ZeroTimeTaken", &["a pool is made that has to be refused"]),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_factory_rejects_each_mutant() {
  let mut seen = BTreeSet::new();
  for found in replay("initBroken", 2000).found {
    let difference = found.difference();
    let listed = MUTANTS.iter().any(|(mode, differences)| *mode == found.mode && differences.contains(&difference));
    assert!(listed, "{difference}, which is not listed: {found:#?}");
    seen.insert((found.mode, difference));
  }
  for (mode, differences) in MUTANTS {
    let first = differences[0];
    assert!(seen.contains(&((*mode).to_owned(), first)), "{mode}: no walk shows that {first}");
  }
}
