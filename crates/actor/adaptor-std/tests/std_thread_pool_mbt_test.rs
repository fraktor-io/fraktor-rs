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
//! on a real `ThreadPoolExecutor` and a real `StdThreadFactory`, with negative
//! controls that name the first divergence of every walk of the broken models
//! (#2176, #2399). `quint-connect` 0.1.2 reads the walks in the order of the file
//! system, so the walk that comes first differs between machines.
//!
//! Each task reports the thread that runs it, and then does what the replay tells
//! it at its gate: it submits the next task to its own pool, returns, or panics.
//! After each input the replay waits until the pool is at rest, as far as its
//! contract says what that is, and then compares.
//!
//! The replay cannot make the operating system refuse a thread, or make a task
//! come at the moment a thread times out. The runs of the model have both.
//! `thread_pool_executor_test.rs` has pools whose threads are refused, and
//! `thread_pool_state_test.rs` the steps after a refusal and after a timeout.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Weak,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::{
  thread_pool::{ThreadPoolConfig, ThreadPoolExecutor},
  StdThreadFactory,
};
use fraktor_actor_port::{DispatcherExecutor, ThreadFactory};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/std_thread_pool.qnt";
const SEED: &str = "0x2399";
const STEPS: usize = 24;
/// How long the real threads get to report what an input leads to.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// The keep-alive time of a walk in which it is over before the next input comes.
const SHORT: Duration = Duration::from_millis(1);
/// That of a walk in which it is never over.
const LONG: Duration = Duration::from_secs(3600);

/// What the replay sees of the pool and of the factory, as `Observed` in the model.
/// A thread that ran no task shows only in `full`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  running: BTreeSet<i64>,
  taken: usize,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  rejected: BTreeSet<i64>,
  /// The numbers of the threads that ran a task, and how many of them ended.
  threads: BTreeSet<i64>,
  ended: usize,
  full: bool,
  factory_names: BTreeSet<i64>,
}

impl Observed {
  /// What the threads have shown so far. A pool has at most two threads at a time,
  /// so a third one takes the place of one that ended.
  fn scenes(&self) -> impl Iterator<Item = &'static str> {
    let scenes = [
      ("two tasks run at once", self.running.len() == 2),
      ("an idle thread ended", self.ended > self.panicked.len()),
      ("a third thread ran a task", self.threads.len() == 3),
      ("a late task was refused", !self.rejected.is_empty()),
    ];
    scenes.into_iter().filter_map(|(scene, shown)| shown.then_some(scene))
  }
}

/// What a running task does next.
enum Order {
  Submit(i64),
  Return,
  Panic,
}

enum Event {
  Started {
    task: i64,
    thread: i64,
    gate: Sender<Order>,
  },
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

/// A task that follows the orders at its gate. A closed gate ends it, because the
/// walk is over.
fn gated(task: i64, pool: Weak<ThreadPoolExecutor>, events: Sender<Event>) -> Box<dyn FnOnce() + Send> {
  Box::new(move || {
    END_NOTICE.with(|notice| {
      notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
    });
    let report = |event| events.send(event).unwrap_or(());
    let (gate, orders) = channel();
    report(Event::Started { task, thread: thread_number(), gate });
    for order in orders {
      match order {
        | Order::Submit(next) => {
          let handle = pool.upgrade().expect("the replay keeps a handle while a task submits");
          let taken = handle.execute(gated(next, Weak::clone(&pool), events.clone())).is_ok();
          // The replay drops the last handle, not this thread.
          drop(handle);
          report(Event::Submitted { task: next, taken });
        },
        | Order::Return => return report(Event::Returned(task)),
        | Order::Panic => {
          report(Event::Panicked(task));
          // Unwinds like a panic without the hook's message.
          resume_unwind(Box::new("replayed panic"));
        },
      }
    }
  })
}

/// The value that the model picked as `name` in this step.
fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let picked = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("the step has no pick `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// The pool of a walk, as the picks of the first step describe it.
#[derive(Clone, Copy, Debug)]
struct Setup {
  core: usize,
  core_timeout: bool,
  times_out: bool,
}

impl Setup {
  fn of(step: &Step) -> Result<Self> {
    let (core, core_timeout, times_out) = (pick(step, "core")?, pick(step, "coreTimeout")?, pick(step, "timesOut")?);
    Ok(Self { core, core_timeout, times_out })
  }

  fn config(self) -> ThreadPoolConfig {
    let keep_alive_time = if self.times_out { SHORT } else { LONG };
    ThreadPoolConfig::new(self.core).with_keep_alive_time(keep_alive_time).with_allow_core_timeout(self.core_timeout)
  }

  /// The most threads of the pool.
  fn limit(self) -> usize {
    self.core.max(1)
  }

  /// Whether an idle thread of the open pool is still there at the next input.
  fn keeps_idle_threads(self) -> bool {
    !self.times_out || (!self.core_timeout && self.core > 0)
  }
}

struct Replay {
  setup: Setup,
  pool: Option<Arc<ThreadPoolExecutor>>,
  factory: Arc<StdThreadFactory>,
  events: Receiver<Event>,
  sender: Sender<Event>,
  /// The gates of the tasks that run.
  gates: BTreeMap<i64, Sender<Order>>,
  observed: Observed,
  /// How many tasks were submitted and told to end, and how many threads the
  /// factory was asked for.
  submitted: usize,
  released: usize,
  factory_threads: usize,
  closed: bool,
}

impl Replay {
  fn new(setup: Setup) -> Self {
    let (sender, events) = channel();
    Self {
      setup,
      pool: Some(Arc::new(ThreadPoolExecutor::new("mbt-pool", setup.config()))),
      factory: Arc::new(StdThreadFactory::new("mbt-factory")),
      events,
      sender,
      gates: BTreeMap::new(),
      observed: Observed::default(),
      submitted: 0,
      released: 0,
      factory_threads: 0,
      closed: false,
    }
  }

  fn pool(&self) -> Result<&Arc<ThreadPoolExecutor>> {
    Ok(self.pool.as_ref().ok_or_else(|| io::Error::other("the replay dropped the pool"))?)
  }

  fn count(&mut self, task: i64, taken: bool) {
    if taken {
      self.observed.taken += 1;
    } else {
      self.observed.rejected.insert(task);
    }
  }

  fn submit(&mut self) -> Result {
    let task = self.next_task()?;
    let pool = self.pool()?;
    let taken = pool.execute(gated(task, Arc::downgrade(pool), self.sender.clone())).is_ok();
    self.count(task, taken);
    Ok(())
  }

  /// The running task that the step picks submits the next one.
  fn submit_from(&mut self, step: &Step) -> Result {
    let next = self.next_task()?;
    self.order(step, Order::Submit(next))
  }

  fn next_task(&mut self) -> Result<i64> {
    self.submitted += 1;
    Ok(i64::try_from(self.submitted)?)
  }

  fn release(&mut self, step: &Step, order: Order) -> Result {
    self.released += 1;
    self.order(step, order)
  }

  fn order(&self, step: &Step, order: Order) -> Result {
    let task: i64 = pick(step, "t")?;
    let gate = self.gates.get(&task).ok_or_else(|| io::Error::other(format!("the task {task} does not run")))?;
    Ok(gate.send(order)?)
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
        self.observed.running.insert(task);
        self.observed.threads.insert(thread);
      },
      | Event::Submitted { task, taken } => self.count(task, taken),
      | Event::Returned(task) => {
        self.gates.remove(&task);
        self.observed.running.remove(&task);
        self.observed.done.insert(task);
      },
      | Event::Panicked(task) => {
        self.gates.remove(&task);
        self.observed.running.remove(&task);
        self.observed.panicked.insert(task);
      },
      | Event::ThreadEnded => self.observed.ended += 1,
      | Event::FactoryThread(number) => {
        self.observed.factory_names.insert(number);
      },
    }
  }

  /// Whether a thread without a task stays until the next input.
  fn keeps_idle_threads(&self) -> bool {
    !self.closed && self.setup.keeps_idle_threads()
  }

  /// Whether every report that the inputs so far lead to has come.
  fn is_settled(&self) -> bool {
    let Observed { running, taken, done, panicked, rejected, threads, ended, factory_names, .. } = &self.observed;
    let released = done.len() + panicked.len();
    // A thread whose task panicked ends in any case.
    let gone = if self.keeps_idle_threads() { panicked.len() } else { threads.len().saturating_sub(running.len()) };
    taken + rejected.len() == self.submitted
      && released == self.released
      && running.len() == self.setup.limit().min(taken.saturating_sub(released))
      && *ended == gone
      && factory_names.len() == self.factory_threads
  }

  /// Waits for the reports, up to the limit, and returns whether all of them came.
  /// The comparison names what is missing.
  fn settle(&mut self) -> bool {
    let limit = Instant::now() + dilated(SETTLE_LIMIT);
    let mut in_time = true;
    while in_time && !self.is_settled() {
      match self.events.recv_timeout(limit.saturating_duration_since(Instant::now())) {
        | Ok(event) => self.note(event),
        | Err(_) => in_time = false,
      }
    }
    // What the pool does beyond that shows in the state too.
    while let Ok(event) = self.events.try_recv() {
      self.note(event);
    }
    self.observed.full = self.is_full(limit);
    in_time && Instant::now() < limit
  }

  /// The answer of the pool, once each of its threads runs a task or waits for
  /// one. A task reports its end before the pool counts the thread as vacant.
  fn is_full(&self, limit: Instant) -> bool {
    let Some(pool) = &self.pool else { return true };
    let threads = self.setup.limit().min(self.observed.taken);
    let expected = !self.keeps_idle_threads() || self.observed.running.len() >= threads;
    while pool.is_at_full_throttle() != expected && Instant::now() < limit {
      thread::yield_now();
    }
    pool.is_at_full_throttle()
  }

  /// Gives the threads the input of a step and returns whether they came to rest
  /// in time.
  fn apply(&mut self, step: &Step) -> Result<bool> {
    match step.action_taken.as_str() {
      | "start" | "startBroken" => {},
      | "replaySubmit" => self.submit()?,
      | "replayBurst" => {
        self.submit()?;
        self.submit()?;
      },
      | "replayReenter" => self.submit_from(step)?,
      | "replayRepeat" => {
        self.submit_from(step)?;
        self.release(step, Order::Return)?;
      },
      | "replayFinish" => self.release(step, Order::Return)?,
      | "replayPanic" => self.release(step, Order::Panic)?,
      | "replayStay" => thread::sleep(dilated(SHORT * 5)),
      | "replayClose" => {
        self.pool()?.shutdown();
        self.closed = true;
      },
      | "replayDrop" => {
        self.pool = None;
        self.closed = true;
      },
      | "replayFactory" => self.start_factory_thread(false),
      | "replayFactoryNested" => self.start_factory_thread(true),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(self.settle())
  }
}

/// The first state of a walk in which the model and the real threads differ.
#[derive(Debug)]
struct Divergence {
  /// The broken mode of the model, or nothing.
  mode: String,
  input: String,
  model: Observed,
  real: Observed,
}

impl Divergence {
  /// Names what is wrong in the model, so that a control can tell the fault it
  /// expects.
  fn difference(&self) -> &'static str {
    let Self { model, real, .. } = self;
    let answers = |side: &Observed| side.taken + side.rejected.len();
    let differences = [
      (model.factory_names != real.factory_names, "the threads of the factory have other numbers"),
      (answers(model) < answers(real), "a task that submits gets no answer"),
      (model.taken > real.taken, "a late task is taken"),
      (model.running.len() < real.running.len(), "a task that was taken does not run"),
      (model.running.len() > real.running.len(), "more tasks run than the core has threads"),
      (model.threads != real.threads, "a task gets another thread"),
      (model.ended > real.ended, "a thread ends that has to stay"),
      (model.ended < real.ended, "a thread stays that has to end"),
      (model.full && !real.full, "a pool with a vacant thread is full"),
      (!model.full && real.full, "a pool without a vacant thread is not full"),
    ];
    differences.into_iter().find_map(|(holds, name)| holds.then_some(name)).unwrap_or("not listed")
  }
}

/// What the walks of one replay have shown so far.
#[derive(Debug, Default)]
struct Walks {
  count: usize,
  mode: String,
  input: String,
  /// Whether the current walk has diverged, so that the rest of it says nothing.
  diverged: bool,
  /// Whether the real threads missed the limit. Each later walk could miss it too.
  stalled: bool,
  /// The inputs and the scenes of the states that were compared.
  shown: BTreeSet<String>,
  /// The first divergence of each walk that has one.
  found: Vec<Divergence>,
}

impl Walks {
  /// Notes the action that comes next. Returns whether to replay it.
  fn enter(&mut self, step: &Step) -> bool {
    if step.action_taken.starts_with("start") {
      self.count += 1;
      self.diverged = false;
      self.mode = pick(step, "mode").map_or_else(|_| String::new(), |Named { tag }| tag);
    }
    step.action_taken.trim_start_matches("replay").clone_into(&mut self.input);
    !self.diverged
  }

  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged {
      return;
    }
    if model == real {
      self.shown.extend(real.scenes().map(str::to_owned));
      self.shown.insert(self.input.clone());
    } else {
      self.diverged = true;
      let (mode, input) = (self.mode.clone(), self.input.clone());
      self.found.push(Divergence { mode, input, model: model.clone(), real: real.clone() });
    }
  }
}

/// A value of a variant type of the model that carries nothing.
#[derive(Deserialize)]
struct Named {
  tag: String,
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
    Observed::deserialize(deserializer).map(Self::Model)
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
  replay: Option<Replay>,
  walks: Rc<RefCell<Walks>>,
}

impl State<PoolDriver> for Side {
  fn from_driver(driver: &PoolDriver) -> Result<Self> {
    let observed = driver.replay.as_ref().map(|replay| replay.observed.clone()).unwrap_or_default();
    Ok(Self::Real(observed, Rc::clone(&driver.walks)))
  }
}

impl Driver for PoolDriver {
  type State = Side;

  fn step(&mut self, step: &Step) -> Result {
    if !self.walks.borrow_mut().enter(step) {
      return Ok(());
    }
    if step.action_taken.starts_with("start") {
      // The pool of the last walk goes with its replay.
      self.replay = Some(Replay::new(Setup::of(step)?));
    }
    let replay = self.replay.as_mut().ok_or_else(|| io::Error::other("the walk has no start"))?;
    self.walks.borrow_mut().stalled = !replay.apply(step)?;
    Ok(())
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["shown"], ..DriverConfig::default() }
  }
}

/// Replays `samples` walks of the model that `init` starts.
fn replay(init: &str, samples: usize) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let walks = Rc::new(RefCell::new(Walks::default()));
  let driver = PoolDriver { replay: None, walks: Rc::clone(&walks) };
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("std_thread_pool_replay".to_owned()),
      init: Some(init.to_owned()),
      step: Some("replayStep".to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let ran = run_test(driver, config);
  let walks = walks.take();
  assert!(!walks.stalled, "{init}: the threads did not come to rest after {}: {:#?}", walks.input, walks.found.last());
  ran.unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  assert_eq!(walks.count, samples, "{init}: quint left walks out");
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_matches_quint_spec() {
  let walks = replay("start", 2000);
  assert!(walks.found.is_empty(), "the threads left the model: {:#?}", walks.found.first());
  let expected = [
    "Burst",
    "Close",
    "Drop",
    "Factory",
    "FactoryNested",
    "Finish",
    "Panic",
    "Reenter",
    "Repeat",
    "Stay",
    "Submit",
    "a late task was refused",
    "a third thread ran a task",
    "an idle thread ended",
    "start",
    "two tasks run at once",
  ];
  assert_eq!(walks.shown.iter().map(String::as_str).collect::<Vec<_>>(), expected);
}

/// Each broken mode with what is wrong in its walks when they first leave the real
/// threads, and the inputs at which they do. The first row of a mode has to come
/// up. The rows after it are rarer.
const MUTANTS: &[(&str, &str, &str)] = &[
  ("AcceptAfterShutdown", "a late task is taken", "Burst Reenter Repeat Submit"),
  ("CoreExpires", "a thread ends that has to stay", "Finish Repeat"),
  ("CoreExpires", "a pool with a vacant thread is full", "Panic"),
  ("CountAfterStart", "more tasks run than the core has threads", "Burst"),
  ("CountAfterStart", "a task gets another thread", "Burst"),
  ("DropQueuedOnShutdown", "a task that was taken does not run", "Finish Panic Repeat"),
  ("EmptyIsFree", "a pool without a vacant thread is not full", "startBroken"),
  ("FactoryCountsFromZero", "the threads of the factory have other numbers", "Factory FactoryNested"),
  ("NeverExpires", "a thread stays that has to end", "Finish Repeat"),
  ("NeverExpires", "a pool without a vacant thread is not full", "Panic"),
  ("NoReplacementAfterPanic", "a task that was taken does not run", "Panic"),
  ("NoReplacementAfterPanic", "a pool with a vacant thread is full", "Panic"),
  ("NoReplacementAfterPanic", "a task gets another thread", "Burst Reenter Repeat Submit"),
  ("PanicCountsTwice", "a task that was taken does not run", "Burst Reenter Submit"),
  ("PanicCountsTwice", "a thread ends that has to stay", "Finish"),
  ("PanicCountsTwice", "a task gets another thread", "Repeat Submit"),
  ("PanicCountsTwice", "a pool with a vacant thread is full", "Panic Submit"),
  ("PanicKeepsBusy", "a pool with a vacant thread is full", "Panic"),
  ("PanicKeepsBusy", "a pool without a vacant thread is not full", "Burst Close Panic"),
  ("ReentrantExecuteBlocks", "a task that submits gets no answer", "Reenter Repeat"),
  ("ReuseIdleBelowCore", "a task that was taken does not run", "Burst"),
  ("ReuseIdleBelowCore", "a task gets another thread", "Submit"),
  ("SilentQueue", "a task that was taken does not run", "Burst Reenter Submit"),
  ("SleepersMissShutdown", "a thread stays that has to end", "Close Drop"),
  ("SleepersMissShutdown", "a pool without a vacant thread is not full", "Close"),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_rejects_each_mutant() {
  let mut seen = BTreeSet::new();
  for found in replay("startBroken", 3000).found {
    let difference = found.difference();
    let row = MUTANTS.iter().position(|(mode, listed, inputs)| {
      *mode == found.mode && *listed == difference && inputs.split(' ').any(|input| input == found.input)
    });
    seen.insert(row.unwrap_or_else(|| panic!("{difference}, which is not listed: {found:#?}")));
  }
  for (row, (mode, difference, _)) in MUTANTS.iter().enumerate() {
    let comes_first = row == 0 || MUTANTS[row - 1].0 != *mode;
    assert!(!comes_first || seen.contains(&row), "{mode}: no walk shows that {difference}");
  }
}
