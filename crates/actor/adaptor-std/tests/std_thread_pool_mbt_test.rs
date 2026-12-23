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

//! 1:1 `quint-connect` model-based tests that replay `specs/std_thread_pool.qnt`
//! on a real one-thread `ThreadPoolExecutor` and a real `StdThreadFactory`, with
//! negative controls that name the first divergence of every walk of each broken
//! model (#2176, #2158). `quint-connect` 0.1.2 reads the walks in the order of the
//! file system, so the walk that comes first differs between machines.
//!
//! Each task reports the thread that runs it and waits at its gate until
//! `release` opens it. A `Panics` task then unwinds, and a `Reenters` task submits
//! the next task to its own pool. After each input the replay waits for the
//! reports that the input leads to, and then compares.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  num::NonZeroUsize,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_std::{thread_pool::ThreadPoolExecutor, StdThreadFactory};
use fraktor_actor_port::{DispatcherExecutor, ThreadFactory};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/std_thread_pool.qnt";
const SEED: &str = "0x2176";
const SAMPLES: usize = 1000;
/// More steps than a walk takes until the pool has ended.
const STEPS: usize = 14;
/// How long the real threads get to report what an input leads to.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
  /// The task that runs, or 0.
  running: i64,
  /// The number of the thread that started each task.
  ran_on: BTreeMap<i64, i64>,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  rejected: BTreeSet<i64>,
  /// Whether the pool is shut down and every thread that ran a task has ended.
  ended: bool,
  /// The numbers of the factory's threads.
  factory_names: BTreeSet<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  shutdown: bool,
  thread_alive: bool,
  running: i64,
  ran_on: BTreeMap<i64, i64>,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  rejected: BTreeSet<i64>,
  factory_names: BTreeSet<i64>,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    Self {
      running: model.running,
      ran_on: model.ran_on.into_iter().filter(|(_, thread)| *thread != 0).collect(),
      done: model.done,
      panicked: model.panicked,
      rejected: model.rejected,
      ended: model.shutdown && !model.thread_alive,
      factory_names: model.factory_names,
    }
  }
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Kind {
  Plain,
  Panics,
  Reenters,
}

enum Event {
  Started {
    task: i64,
    thread: i64,
    gate: Sender<()>,
  },
  /// A re-entering task submitted this one.
  Submitted {
    task: i64,
    taken: bool,
  },
  Returned(i64),
  Panicked(i64),
  /// A pool thread that ran a task has ended.
  ThreadEnded,
  FactoryThread(i64),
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

/// The number at the end of the current thread's name, `<name>-<n>`.
fn thread_number() -> i64 {
  let current = thread::current();
  let number = current.name().and_then(|name| name.rsplit('-').next()).and_then(|digits| digits.parse().ok());
  number.expect("a thread's name ends in its number")
}

/// A task that waits at its gate and then acts as `kind` says. A closed gate ends
/// it, because the replay is over.
fn gated(task: i64, kind: Kind, pool: Weak<ThreadPoolExecutor>, events: Sender<Event>) -> Box<dyn FnOnce() + Send> {
  Box::new(move || {
    END_NOTICE.with(|notice| {
      notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
    });
    let report = |event| events.send(event).unwrap_or(());
    let (gate, opened) = channel();
    report(Event::Started { task, thread: thread_number(), gate });
    if opened.recv().is_err() {
      return;
    }
    match kind {
      | Kind::Plain => {},
      | Kind::Panics => {
        report(Event::Panicked(task));
        // Unwinds like a panic without the hook's message.
        resume_unwind(Box::new("replayed panic"));
      },
      | Kind::Reenters => {
        let next = gated(task + 1, Kind::Plain, Weak::clone(&pool), events.clone());
        let pool = pool.upgrade().expect("the replay keeps a handle for a re-entering task");
        let taken = pool.execute(next).is_ok();
        // The replay drops the last handle, not this thread.
        drop(pool);
        report(Event::Submitted { task: task + 1, taken });
      },
    }
    report(Event::Returned(task));
  })
}

struct Replay {
  pool: Option<Arc<ThreadPoolExecutor>>,
  factory: Arc<StdThreadFactory>,
  events: Receiver<Event>,
  sender: Sender<Event>,
  /// The gates of the tasks that run.
  gates: BTreeMap<i64, Sender<()>>,
  observed: Observed,
  submitted: i64,
  taken: usize,
  released: usize,
  factory_threads: usize,
  ended_threads: usize,
  closed: bool,
}

impl Replay {
  fn new() -> Self {
    let (sender, events) = channel();
    Self {
      pool: Some(Arc::new(ThreadPoolExecutor::new("mbt-pool", NonZeroUsize::MIN))),
      factory: Arc::new(StdThreadFactory::new("mbt-factory")),
      events,
      sender,
      gates: BTreeMap::new(),
      observed: Observed::default(),
      submitted: 0,
      taken: 0,
      released: 0,
      factory_threads: 0,
      ended_threads: 0,
      closed: false,
    }
  }

  fn pool(&self) -> Result<&Arc<ThreadPoolExecutor>> {
    Ok(self.pool.as_ref().ok_or_else(|| io::Error::other("the replay dropped the pool"))?)
  }

  fn count(&mut self, task: i64, taken: bool) {
    if taken {
      self.taken += 1;
    } else {
      self.observed.rejected.insert(task);
    }
  }

  fn execute(&mut self, kind: Kind) -> Result {
    let task = self.submitted + 1;
    let pool = self.pool()?;
    let taken = pool.execute(gated(task, kind, Arc::downgrade(pool), self.sender.clone())).is_ok();
    self.count(task, taken);
    // The model gives the task after a re-entering one to its own submission.
    self.submitted = if kind == Kind::Reenters { task + 1 } else { task };
    Ok(())
  }

  fn release(&mut self) -> Result {
    let gate = self.gates.remove(&self.observed.running).ok_or_else(|| io::Error::other("no task runs"))?;
    gate.send(())?;
    self.released += 1;
    Ok(())
  }

  fn start_factory_thread(&mut self, nested: bool) {
    self.factory_threads += if nested { 2 } else { 1 };
    let (factory, events) = (Arc::clone(&self.factory), self.sender.clone());
    self.factory.spawn(Box::new(move || {
      events.send(Event::FactoryThread(thread_number())).unwrap_or(());
      if nested {
        factory.spawn(Box::new(move || events.send(Event::FactoryThread(thread_number())).unwrap_or(())));
      }
    }));
  }

  fn note(&mut self, event: Event) {
    match event {
      | Event::Started { task, thread, gate } => {
        self.gates.insert(task, gate);
        self.observed.ran_on.insert(task, thread);
      },
      | Event::Submitted { task, taken } => self.count(task, taken),
      | Event::Returned(task) => {
        self.observed.done.insert(task);
      },
      | Event::Panicked(task) => {
        self.observed.panicked.insert(task);
      },
      | Event::ThreadEnded => self.ended_threads += 1,
      | Event::FactoryThread(number) => {
        self.observed.factory_names.insert(number);
      },
    }
  }

  fn has_ended(&self) -> bool {
    let threads: BTreeSet<_> = self.observed.ran_on.values().collect();
    self.closed && self.gates.is_empty() && threads.len() == self.ended_threads
  }

  /// Whether every report that the inputs so far lead to has come.
  fn is_settled(&self) -> bool {
    let Observed { ran_on, done, panicked, factory_names, .. } = &self.observed;
    let rests = ran_on.len() == self.taken && (!self.closed || self.has_ended());
    done.len() + panicked.len() == self.released
      && factory_names.len() == self.factory_threads
      && (!self.gates.is_empty() || rests)
  }

  /// Waits for the reports, up to the limit, and returns whether all of them came.
  /// The comparison names what is missing.
  fn settle(&mut self) -> bool {
    let mut in_time = true;
    while in_time && !self.is_settled() {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT)) {
        | Ok(event) => self.note(event),
        | Err(_) => in_time = false,
      }
    }
    // What the pool does beyond that shows in the state too.
    while let Ok(event) = self.events.try_recv() {
      self.note(event);
    }
    self.observed.running = self.gates.keys().next().copied().unwrap_or(0);
    self.observed.ended = self.has_ended();
    in_time
  }

  /// Gives the threads the input of a step and returns whether they came to rest
  /// in time.
  fn apply(&mut self, step: &Step) -> Result<bool> {
    match step.action_taken.as_str() {
      | init if init.starts_with("init") => *self = Self::new(),
      | "execute" => {
        let kind = step.nondet_picks.get("k").ok_or_else(|| io::Error::other("the task has no kind"))?;
        self.execute(Kind::deserialize(kind.clone())?)?;
      },
      | "release" => self.release()?,
      | "shutdownPool" => {
        self.pool()?.shutdown();
        self.closed = true;
      },
      | "dropLastHandle" => {
        self.pool = None;
        self.closed = true;
      },
      | "factorySpawn" => self.start_factory_thread(false),
      | "factorySpawnNested" => self.start_factory_thread(true),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(self.settle())
  }
}

/// The first state of a walk in which the model and the real threads differ.
#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

impl Divergence {
  /// Names the difference, so that a control can tell the one it expects.
  fn difference(&self) -> &'static str {
    let Self { model, real, .. } = self;
    if model.running == 0 && real.running != 0 {
      "a task that was taken does not run"
    } else if real.done.contains(&model.running) {
      "a task that submits does not end"
    } else if model.rejected.len() < real.rejected.len() {
      "a late task is taken"
    } else if model.factory_names.contains(&0) {
      "a thread has the number 0"
    } else {
      "not listed"
    }
  }
}

/// What the walks of one replay have shown so far.
#[derive(Debug, Default)]
struct Walks {
  action: String,
  /// Whether the current walk has diverged, so that the rest of it says nothing.
  diverged: bool,
  /// Whether the real threads missed the limit. Each later walk could miss it too.
  stalled: bool,
  compared: BTreeSet<String>,
  /// The first divergence of each walk that has one.
  found: Vec<Divergence>,
}

impl Walks {
  /// Notes the action that comes next. Returns whether to replay it.
  fn enter(&mut self, action: &str) -> bool {
    if action.starts_with("init") {
      self.diverged = false;
    }
    action.clone_into(&mut self.action);
    !self.diverged
  }

  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    if model != real {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), model: model.clone(), real: real.clone() });
    }
  }
}

/// The state of the model, or that of the real threads with the walks that note
/// how the two compare.
#[derive(Debug)]
enum Side {
  Model(Observed),
  Real(Observed, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|model| Self::Model(model.into()))
  }
}

impl PartialEq for Side {
  /// Notes a divergence and lets the replay go on with the next walk, unless the
  /// real threads missed the limit.
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    let mut walks = walks.borrow_mut();
    walks.compare(model, real);
    !walks.stalled
  }
}

struct PoolDriver {
  replay: Replay,
  walks: Rc<RefCell<Walks>>,
}

impl State<PoolDriver> for Side {
  fn from_driver(driver: &PoolDriver) -> Result<Self> {
    Ok(Self::Real(driver.replay.observed.clone(), Rc::clone(&driver.walks)))
  }
}

impl Driver for PoolDriver {
  type State = Side;

  fn step(&mut self, step: &Step) -> Result {
    if self.walks.borrow_mut().enter(&step.action_taken) {
      self.walks.borrow_mut().stalled = !self.replay.apply(step)?;
    }
    Ok(())
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["s"], ..DriverConfig::default() }
  }
}

/// Replays the walks of the model that `init` starts.
fn replay(init: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let walks = Rc::new(RefCell::new(Walks::default()));
  let driver = PoolDriver { replay: Replay::new(), walks: Rc::clone(&walks) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: Some(init.to_owned()),
      step: Some("replayStep".to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let ran = run_test(driver, config);
  let walks = walks.take();
  assert!(!walks.stalled, "{init}: the threads did not come to rest after {}: {:#?}", walks.action, walks.found.last());
  ran.unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.found.is_empty(), "the threads left the model: {:#?}", walks.found.first());
  let inputs = ["dropLastHandle", "execute", "factorySpawn", "factorySpawnNested", "init", "release", "shutdownPool"];
  assert_eq!(walks.compared.iter().map(String::as_str).collect::<Vec<_>>(), inputs);
}

/// Each broken model, with every action at which one of its walks first leaves the
/// real threads and how it differs there.
const MUTANTS: &[(&str, &[(&str, &str)])] = &[
  ("initDropQueuedOnShutdown", &[("release", "a task that was taken does not run")]),
  ("initAcceptAfterShutdown", &[("execute", "a late task is taken"), ("release", "a late task is taken")]),
  (
    "initNoReplacementAfterPanic",
    &[("execute", "a task that was taken does not run"), ("release", "a task that was taken does not run")],
  ),
  ("initReentrantExecuteBlocks", &[("release", "a task that submits does not end")]),
  (
    "initFactoryCountsFromZero",
    &[("factorySpawn", "a thread has the number 0"), ("factorySpawnNested", "a thread has the number 0")],
  ),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_rejects_each_mutant() {
  for (init, expected) in MUTANTS {
    let found = replay(init).found;
    let shown: BTreeSet<_> = found.iter().map(|found| (found.action.as_str(), found.difference())).collect();
    assert_eq!(shown, expected.iter().copied().collect(), "{init}: {found:#?}");
  }
}
