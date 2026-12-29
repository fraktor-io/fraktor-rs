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

//! 1:1 `quint-connect` model-based tests that replay `specs/interface/std_thread_pool_contract.qnt`
//! on a real `ThreadPoolExecutor`, with negative controls that name the first
//! divergence of every walk of the broken models (#2176, #2399). `quint-connect`
//! 0.1.2 reads the walks in the order of the file system, so the walk that comes
//! first differs between machines.
//!
//! Each task reports the thread that runs it, and then does what the replay tells
//! it at its gate: it submits the next task to its own pool, returns, or panics.
//! After each input the replay waits until the pool is at rest, as far as its
//! contract says what that is, and then compares.
//!
//! The replay cannot make the operating system refuse a thread, or make a task
//! come at the moment a thread times out. The runs of the model have both.
//! `thread_pool_sections_mbt_test.rs` replays such walks on the state of the pool,
//! and `thread_pool_executor_test.rs` has pools whose threads are refused.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  num::NonZeroUsize,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Weak,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::thread_pool::{ThreadPoolConfig, ThreadPoolExecutor};
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/interface/std_thread_pool_contract.qnt";
const SEED: &str = "0x2399";
const STEPS: usize = 24;
/// How long the real threads get to report what an input leads to.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// The keep-alive time of a walk in which it is over before the next input comes.
const SHORT: Duration = Duration::from_millis(1);
/// That of a walk in which it is never over.
const LONG: Duration = Duration::from_secs(3600);

/// What the replay sees of the pool, as `Observed` in the model. A thread that ran
/// no task shows only in `full`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  running: BTreeSet<i64>,
  taken: usize,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  rejected: BTreeSet<i64>,
  caller_ran: BTreeSet<i64>,
  /// The numbers of the threads that ran a task, and how many of them ended.
  threads: BTreeSet<i64>,
  ended: usize,
  full: bool,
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
      ("a task ran on the caller thread", !self.caller_ran.is_empty()),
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
  /// A task executed synchronously on the calling thread (`RunOnCaller`).
  RanOnCaller(i64),
  /// A pool thread that ran a task has ended.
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

/// The number at the end of the current thread's name, `<name>-<n>`.
fn thread_number() -> i64 {
  let current = thread::current();
  let number = current.name().and_then(|name| name.rsplit('-').next()).and_then(|digits| digits.parse().ok());
  number.expect("a thread's name ends in its number")
}

/// A task that follows the orders at its gate. A closed gate ends it, because the
/// walk is over. If the executor runs the task synchronously inside `execute` on
/// `caller_id` (`RunOnCaller`), it reports completion immediately without blocking
/// on a gate.
fn gated(
  task: i64,
  pool: Weak<ThreadPoolExecutor>,
  events: Sender<Event>,
  caller_id: ThreadId,
  in_execute: Arc<AtomicBool>,
) -> Runnable {
  Runnable::new(move || {
    let report = |event| events.send(event).unwrap_or(());
    if thread::current().id() == caller_id && in_execute.load(Ordering::Acquire) {
      report(Event::RanOnCaller(task));
      return;
    }
    END_NOTICE.with(|notice| {
      notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
    });
    let (gate, orders) = channel();
    report(Event::Started { task, thread: thread_number(), gate });
    for order in orders {
      match order {
        | Order::Submit(next) => {
          let handle = pool.upgrade().expect("the replay keeps a handle while a task submits");
          let executing = Arc::new(AtomicBool::new(true));
          let taken = handle
            .execute(gated(next, Weak::clone(&pool), events.clone(), thread::current().id(), Arc::clone(&executing)))
            .is_ok();
          executing.store(false, Ordering::Release);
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
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step has no pick `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Whether `step` is the initial state of a walk. Quint's `--mbt` simulator
/// occasionally stamps the previous trace's `replayStep` name onto state 0,
/// while still populating the `start` / `startBroken` `core` pick only on state 0.
fn is_start(step: &dyn StepView) -> bool {
  step.action_taken().starts_with("start") || pick::<usize>(step, "core").is_ok()
}

/// The pool of a walk, as the picks of the first step describe it.
#[derive(Clone, Copy, Debug)]
struct Setup {
  core: usize,
  max_pool: usize,
  queue_cap: Option<NonZeroUsize>,
  core_timeout: bool,
  times_out: bool,
}

impl Setup {
  fn of(step: &dyn StepView) -> Result<Self> {
    let core: usize = pick(step, "core")?;
    let max_pool: usize = pick(step, "maxPool")?;
    let raw_cap: i64 = pick(step, "queueCap")?;
    let queue_cap = if raw_cap < 0 { None } else { NonZeroUsize::new(usize::try_from(raw_cap)?) };
    let core_timeout: bool = pick(step, "coreTimeout")?;
    let times_out: bool = pick(step, "timesOut")?;
    Ok(Self { core, max_pool, queue_cap, core_timeout, times_out })
  }

  fn config(self) -> ThreadPoolConfig {
    let keep_alive_time = if self.times_out { SHORT } else { LONG };
    ThreadPoolConfig::new(self.core)
      .with_max_pool_size(self.max_pool)
      .with_task_queue_size(self.queue_cap)
      .with_keep_alive_time(keep_alive_time)
      .with_allow_core_timeout(self.core_timeout)
  }
}

struct Replay {
  setup: Setup,
  pool: Option<Arc<ThreadPoolExecutor>>,
  events: Receiver<Event>,
  sender: Sender<Event>,
  /// The gates of the tasks that run.
  gates: BTreeMap<i64, Sender<Order>>,
  observed: Observed,
  /// How many tasks were submitted, and how many were told to end.
  submitted: usize,
  released: usize,
  closed: bool,
  /// Expected settled counts of the real executor after applying inputs.
  expected_live: usize,
  expected_live_ran: usize,
  expected_running: usize,
  expected_queued: usize,
  expected_ended: usize,
}

impl Replay {
  fn new(setup: Setup) -> Self {
    let (sender, events) = channel();
    Self {
      setup,
      pool: Some(Arc::new(ThreadPoolExecutor::new("mbt-pool", setup.config()))),
      events,
      sender,
      gates: BTreeMap::new(),
      observed: Observed::default(),
      submitted: 0,
      released: 0,
      closed: false,
      expected_live: 0,
      expected_live_ran: 0,
      expected_running: 0,
      expected_queued: 0,
      expected_ended: 0,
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

  fn record_submit(&mut self) {
    if self.closed {
      return;
    }
    if self.expected_live < self.setup.core || self.expected_live == 0 {
      self.expected_live += 1;
      self.expected_running += 1;
      self.expected_live_ran += 1;
    } else if self.expected_running < self.expected_live {
      self.expected_running += 1;
      self.expected_live_ran = self.expected_live_ran.max(self.expected_running);
    } else if self.setup.queue_cap.is_none_or(|cap| self.expected_queued < cap.get()) {
      self.expected_queued += 1;
    } else if self.expected_live < self.setup.max_pool {
      self.expected_live += 1;
      self.expected_running += 1;
      self.expected_live_ran += 1;
    }
  }

  fn record_return(&mut self) {
    self.expected_running -= 1;
    if self.expected_queued > 0 {
      self.expected_queued -= 1;
      self.expected_running += 1;
    } else if self.closed || (self.setup.times_out && (self.setup.core_timeout || self.expected_live > self.setup.core))
    {
      self.expected_live -= 1;
      self.expected_live_ran -= 1;
      self.expected_ended += 1;
    }
  }

  fn record_panic(&mut self) {
    self.expected_running -= 1;
    self.expected_live_ran -= 1;
    self.expected_ended += 1;
    if self.closed && self.expected_queued == 0 {
      self.expected_live -= 1;
    } else if self.expected_queued > 0 {
      self.expected_queued -= 1;
      self.expected_running += 1;
      self.expected_live_ran += 1;
    } else if self.closed || (self.setup.times_out && (self.setup.core_timeout || self.expected_live > self.setup.core))
    {
      self.expected_live -= 1;
    }
  }

  fn record_close(&mut self) {
    self.closed = true;
    self.expected_ended += self.expected_live_ran.saturating_sub(self.expected_running);
    self.expected_live_ran = self.expected_running;
    self.expected_live = self.expected_running;
  }

  fn submit(&mut self) -> Result {
    let task = self.next_task()?;
    let pool = self.pool()?;
    let executing = Arc::new(AtomicBool::new(true));
    let taken = pool
      .execute(gated(task, Arc::downgrade(pool), self.sender.clone(), thread::current().id(), Arc::clone(&executing)))
      .is_ok();
    executing.store(false, Ordering::Release);
    self.count(task, taken);
    self.record_submit();
    Ok(())
  }

  /// Two tasks come one after the other. Returns whether the threads came to rest.
  ///
  /// When the two would race, the first one gets its thread before the second one
  /// comes. So the real pool has one outcome, whatever the model holds.
  fn burst(&mut self) -> Result<bool> {
    let races = self.next_task_races();
    self.submit()?;
    if races && !self.settle() {
      return Ok(false);
    }
    self.submit()?;
    Ok(self.settle())
  }

  /// Whether the next task starts the first thread of a pool without a core. That
  /// thread takes the task out of the limited queue, so a task right behind it finds
  /// the queue full or empty. `replayBurst` rules this out by the threads that the
  /// model counts, and a broken model may count one that has ended.
  fn next_task_races(&self) -> bool {
    self.setup.queue_cap.is_some() && self.setup.core == 0 && self.expected_live == 0
  }

  /// The running task that the step picks submits the next one.
  fn submit_from(&mut self, step: &dyn StepView) -> Result {
    let next = self.next_task()?;
    self.order(pick(step, "t")?, Order::Submit(next))?;
    self.record_submit();
    Ok(())
  }

  fn next_task(&mut self) -> Result<i64> {
    self.submitted += 1;
    Ok(i64::try_from(self.submitted)?)
  }

  fn release(&mut self, task: i64, order: Order) -> Result {
    self.released += 1;
    let is_panic = matches!(order, Order::Panic);
    self.order(task, order)?;
    if is_panic {
      self.record_panic();
    } else {
      self.record_return();
    }
    Ok(())
  }

  fn order(&self, task: i64, order: Order) -> Result {
    let gate = self.gates.get(&task).ok_or_else(|| io::Error::other(format!("the task {task} does not run")))?;
    Ok(gate.send(order)?)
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
      | Event::RanOnCaller(task) => {
        self.observed.done.insert(task);
        self.observed.caller_ran.insert(task);
      },
      | Event::ThreadEnded => self.observed.ended += 1,
    }
  }

  /// Whether every report that the inputs so far lead to has come.
  fn is_settled(&self) -> bool {
    let Observed { running, taken, done, panicked, rejected, caller_ran, ended, .. } = &self.observed;
    taken + rejected.len() == self.submitted
      && done.len() + panicked.len() == self.released + caller_ran.len()
      && running.len() == self.expected_running
      && *ended == self.expected_ended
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
    let expected = self.expected_running >= self.expected_live;
    while pool.is_at_full_throttle() != expected && Instant::now() < limit {
      thread::yield_now();
    }
    pool.is_at_full_throttle()
  }

  /// Gives the threads the input of a step and returns whether they came to rest
  /// in time.
  fn apply(&mut self, step: &dyn StepView) -> Result<bool> {
    if is_start(step) {
      return Ok(self.settle());
    }
    match step.action_taken() {
      | "replaySubmit" => self.submit()?,
      | "replayBurst" => return self.burst(),
      | "replayReenter" => self.submit_from(step)?,
      | "replayRepeat" => {
        self.submit_from(step)?;
        self.release(pick(step, "t")?, Order::Return)?;
      },
      | "replayFinish" => self.release(pick(step, "t")?, Order::Return)?,
      | "replayPanic" => self.release(pick(step, "t")?, Order::Panic)?,
      | "replayStay" => thread::sleep(dilated(SHORT * 5)),
      | "replayClose" => {
        self.pool()?.shutdown();
        self.record_close();
      },
      | "replayDrop" => {
        self.pool = None;
        self.record_close();
      },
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
      (answers(model) < answers(real), "a task that submits gets no answer"),
      (model.taken > real.taken, "a late task is taken"),
      (
        model.taken < real.taken && !real.caller_ran.is_empty(),
        "an overflow task is rejected instead of running on caller",
      ),
      (model.caller_ran.len() > real.caller_ran.len(), "a task runs on caller instead of growing to max pool"),
      (
        model.caller_ran.len() < real.caller_ran.len() && model.running.len() > real.running.len(),
        "a pool grows past max pool instead of running on caller",
      ),
      (
        model.caller_ran.len() < real.caller_ran.len(),
        "a task is queued past bounded capacity instead of running on caller",
      ),
      (model.running.len() < real.running.len(), "a task that was taken does not run"),
      (model.running.len() > real.running.len(), "more tasks run than the core has threads"),
      (model.running != real.running, "a different task runs"),
      (model.threads != real.threads, "a task gets another thread"),
      (model.ended > real.ended, "a thread ends that has to stay"),
      (model.ended < real.ended, "a thread stays that has to end"),
      (model.full && !real.full, "a pool with a vacant thread is full"),
      (!model.full && real.full, "a pool without a vacant thread is not full"),
    ];
    differences.into_iter().find_map(|(holds, name)| holds.then_some(name)).unwrap_or("not listed")
  }

  /// The row of `MUTANTS` that lists this divergence.
  fn row(&self) -> usize {
    let difference = self.difference();
    let row = MUTANTS.iter().position(|(mode, listed, inputs)| {
      *mode == self.mode && *listed == difference && inputs.split(' ').any(|input| input == self.input)
    });
    row.unwrap_or_else(|| panic!("{difference}, which is not listed: {self:#?}"))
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
  fn enter(&mut self, step: &dyn StepView) -> bool {
    let starting = is_start(step);
    if starting {
      self.count += 1;
      self.diverged = false;
      self.mode = pick(step, "mode").map_or_else(|_| String::new(), |Named { tag }| tag);
      let label = if self.mode.is_empty() { "start" } else { "startBroken" };
      label.clone_into(&mut self.input);
    } else {
      step.action_taken().trim_start_matches("replay").clone_into(&mut self.input);
    }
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

impl ReplayDriver for PoolDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["shown"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if !self.walks.borrow_mut().enter(step) {
      return Ok(());
    }
    if is_start(step) {
      // The pool of the last walk goes with its replay.
      self.replay = Some(Replay::new(Setup::of(step)?));
    }
    let replay = self.replay.as_mut().ok_or_else(|| io::Error::other("the walk has no start"))?;
    self.walks.borrow_mut().stalled = !replay.apply(step)?;
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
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
  let walks = walks.take();
  assert!(!walks.stalled, "{init}: the threads did not come to rest after {}: {:#?}", walks.input, walks.found.last());
  ran.unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  assert_eq!(walks.count, expected_walks, "{init}: quint left walks out");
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
    "Finish",
    "Panic",
    "Reenter",
    "Repeat",
    "Stay",
    "Submit",
    "a late task was refused",
    "a task ran on the caller thread",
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
  ("CountAfterStart", "a pool grows past max pool instead of running on caller", "Burst"),
  ("CountAfterStart", "a task gets another thread", "Burst"),
  ("DropQueuedOnShutdown", "a task that was taken does not run", "Finish Panic Repeat"),
  ("EmptyIsFree", "a pool without a vacant thread is not full", "startBroken"),
  ("GrowPastMaxPool", "a pool grows past max pool instead of running on caller", "Burst Reenter Repeat Submit"),
  ("NeverExpires", "a thread stays that has to end", "Finish Repeat"),
  ("NeverExpires", "a pool without a vacant thread is not full", "Panic"),
  ("NoGrowthPastCore", "a task runs on caller instead of growing to max pool", "Burst Reenter Repeat Submit"),
  ("NoReplacementAfterPanic", "a task that was taken does not run", "Panic"),
  ("NoReplacementAfterPanic", "a pool with a vacant thread is full", "Panic"),
  ("NoReplacementAfterPanic", "a task gets another thread", "Burst Reenter Repeat Submit"),
  ("PanicCountsTwice", "a task that was taken does not run", "Burst Reenter Submit"),
  ("PanicCountsTwice", "a task runs on caller instead of growing to max pool", "Burst Reenter Repeat Submit"),
  ("PanicCountsTwice", "a different task runs", "Burst"),
  ("PanicCountsTwice", "a thread ends that has to stay", "Finish"),
  ("PanicCountsTwice", "a task gets another thread", "Repeat Submit"),
  ("PanicCountsTwice", "a pool with a vacant thread is full", "Panic Submit"),
  ("PanicKeepsBusy", "a pool with a vacant thread is full", "Panic"),
  ("PanicKeepsBusy", "a pool without a vacant thread is not full", "Burst Close Panic"),
  ("QueuePastCapacity", "a task that was taken does not run", "Burst Reenter Repeat Submit"),
  (
    "QueuePastCapacity",
    "a task is queued past bounded capacity instead of running on caller",
    "Burst Reenter Repeat Submit",
  ),
  ("ReentrantExecuteBlocks", "a task that submits gets no answer", "Reenter Repeat"),
  ("RejectOnOverflow", "an overflow task is rejected instead of running on caller", "Burst Reenter Repeat Submit"),
  ("ReuseIdleBelowCore", "a task that was taken does not run", "Burst"),
  ("ReuseIdleBelowCore", "a task gets another thread", "Submit"),
  ("SilentQueue", "a task that was taken does not run", "Burst Reenter Submit"),
  ("SleepersMissShutdown", "a thread stays that has to end", "Close Drop"),
  ("SleepersMissShutdown", "a pool without a vacant thread is not full", "Close"),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_thread_pool_rejects_each_mutant() {
  let seen: BTreeSet<usize> = replay("startBroken", 3000).found.iter().map(Divergence::row).collect();
  for (row, (mode, difference, _)) in MUTANTS.iter().enumerate() {
    let comes_first = row == 0 || MUTANTS[row - 1].0 != *mode;
    assert!(!comes_first || seen.contains(&row), "{mode}: no walk shows that {difference}");
  }
}

/// After the panic of the only thread, `PanicCountsTwice` has no thread and still
/// counts one. So it lets a burst through that `replayBurst` rules out, and the real
/// pool starts a thread for the first task of it.
#[test]
fn a_burst_on_a_miscounted_pool_has_one_outcome() {
  let setup = Setup { core: 0, max_pool: 2, queue_cap: NonZeroUsize::new(1), core_timeout: false, times_out: true };
  let after = |running| Observed {
    running: BTreeSet::from([running]),
    taken: 3,
    panicked: BTreeSet::from([1]),
    threads: BTreeSet::from([1, 3]),
    ended: 1,
    full: true,
    ..Observed::default()
  };
  for round in 0..200 {
    let mut replay = Replay::new(setup);
    replay.submit().expect("the pool takes the first task");
    assert!(replay.settle(), "the first task did not run: {:?}", replay.observed);
    replay.release(1, Order::Panic).expect("the first task runs");
    assert!(replay.settle(), "the first thread did not end: {:?}", replay.observed);
    assert!(replay.burst().expect("the pool takes two tasks"), "the burst did not end: {:?}", replay.observed);

    let (mode, input) = ("PanicCountsTwice".to_owned(), "Burst".to_owned());
    let found = Divergence { mode, input, model: after(3), real: replay.observed.clone() };
    assert_eq!(MUTANTS[found.row()].1, "a different task runs", "round {round}");
    assert_eq!(found.real, after(2), "round {round}");
  }
}
