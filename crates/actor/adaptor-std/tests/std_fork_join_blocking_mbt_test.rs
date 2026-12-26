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

//! 1:1 `quint-connect` model-based tests replaying
//! `specs/interface/std_fork_join_blocking_contract.qnt` against a real
//! multi-threaded [`ForkJoinExecutor`] using only public APIs
//! (`ForkJoinConfig`, `ForkJoinExecutor`, `blocking`, `DispatcherExecutor`,
//! `Runnable`), with named-divergence negative controls for all 9 broken
//! models (#2715).

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  env, io,
  num::NonZeroUsize,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::thread_pool::{blocking, ForkJoinConfig, ForkJoinExecutor};
use fraktor_actor_port::{DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "specs/interface/std_fork_join_blocking_contract.qnt";
const MAIN: &str = "std_fork_join_blocking_contract";
const SEED: &str = "0x2715";
const POSITIVE_SAMPLES: usize = 15;
const MUTANT_SAMPLES: usize = 15;
const STEPS: usize = 12;
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
const LONG_KEEP_ALIVE: Duration = Duration::from_secs(3600);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
  running_count: i64,
  blocked_count: i64,
  nested_count: i64,
  waiting_count: i64,
  completed_count: i64,
  panicked_count: i64,
  rejected_count: i64,
  closed: bool,
  all_threads_exited: bool,
  full_throttle: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  running_count: i64,
  blocked_count: i64,
  nested_count: i64,
  waiting_count: i64,
  completed_count: i64,
  panicked_count: i64,
  rejected_count: i64,
  closed: bool,
  all_threads_exited: bool,
  full_throttle: bool,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    Self {
      running_count: model.running_count,
      blocked_count: model.blocked_count,
      nested_count: model.nested_count,
      waiting_count: model.waiting_count,
      completed_count: model.completed_count,
      panicked_count: model.panicked_count,
      rejected_count: model.rejected_count,
      closed: model.closed,
      all_threads_exited: model.all_threads_exited,
      full_throttle: model.full_throttle,
    }
  }
}

enum Command {
  EnterBlock,
  EnterNestedBlock,
  ExitNestedBlock,
  ExitBlock,
  ForkAndBlock(Arc<ForkJoinExecutor>),
  PanicInBlock,
  Finish,
}

enum Event {
  Started { thread: String, commands: Sender<Command> },
  Forked(bool),
  EnteredBlock,
  EnteredNestedBlock,
  ExitedNestedBlock,
  ExitedBlock,
  Finished,
  Panicked,
  Ended,
}

struct EndNotice(Sender<Event>);

impl Drop for EndNotice {
  fn drop(&mut self) {
    self.0.send(Event::Ended).unwrap_or(());
  }
}

thread_local! {
  static END_NOTICE: RefCell<Option<EndNotice>> = const { RefCell::new(None) };
}

struct PanicNotice {
  events: Sender<Event>,
  armed: bool,
}

impl Drop for PanicNotice {
  fn drop(&mut self) {
    if self.armed {
      self.events.send(Event::Panicked).unwrap_or(());
    }
  }
}

fn submit_task(pool: &ForkJoinExecutor, events: Sender<Event>) -> bool {
  pool.execute(Runnable::new(move || hold(events))).is_ok()
}

fn run_nested_blocked(commands: &Receiver<Command>, events: &Sender<Event>) {
  events.send(Event::EnteredNestedBlock).unwrap_or(());
  while let Ok(command) = commands.recv() {
    if matches!(command, Command::ExitNestedBlock) {
      return;
    }
  }
}

fn run_blocked(commands: &Receiver<Command>, events: &Sender<Event>) {
  events.send(Event::EnteredBlock).unwrap_or(());
  while let Ok(command) = commands.recv() {
    match command {
      | Command::EnterNestedBlock => {
        blocking(|| run_nested_blocked(commands, events));
        events.send(Event::ExitedNestedBlock).unwrap_or(());
      },
      | Command::ExitBlock => return,
      | Command::PanicInBlock => resume_unwind(Box::new("replayed panic inside blocking")),
      | Command::EnterBlock | Command::ExitNestedBlock | Command::ForkAndBlock(_) | Command::Finish => {},
    }
  }
}

fn hold(events: Sender<Event>) {
  END_NOTICE.with(|notice| {
    notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
  });
  let (cmd_tx, cmd_rx) = channel();
  let thread = thread::current().name().unwrap_or_default().to_owned();
  events.send(Event::Started { thread, commands: cmd_tx }).unwrap_or(());

  let mut panic_notice = PanicNotice { events: events.clone(), armed: true };
  while let Ok(command) = cmd_rx.recv() {
    match command {
      | Command::EnterBlock => {
        blocking(|| run_blocked(&cmd_rx, &events));
        events.send(Event::ExitedBlock).unwrap_or(());
      },
      | Command::ForkAndBlock(pool) => {
        let taken = submit_task(&pool, events.clone());
        drop(pool);
        events.send(Event::Forked(taken)).unwrap_or(());
        blocking(|| run_blocked(&cmd_rx, &events));
        events.send(Event::ExitedBlock).unwrap_or(());
      },
      | Command::Finish => {
        panic_notice.armed = false;
        events.send(Event::Finished).unwrap_or(());
        return;
      },
      | Command::EnterNestedBlock | Command::ExitNestedBlock | Command::ExitBlock | Command::PanicInBlock => {},
    }
  }
  panic_notice.armed = false;
}

fn effective_limit(parallelism: usize, max_pool: usize, min_runnable: usize, blocked: usize) -> usize {
  let eff_min = min_runnable.min(parallelism);
  if blocked == 0 || eff_min == 0 {
    parallelism
  } else {
    parallelism.max(blocked.saturating_add(eff_min)).min(max_pool)
  }
}

fn pick_opt<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Option<T> {
  step.nondet_pick(name).and_then(|picked| T::deserialize(picked.clone()).ok())
}

/// What `ForkJoinConfig` is told.
#[derive(Clone, Copy)]
enum Settings {
  /// Parallelism, `max_pool_size`, and `minimum_runnable`.
  Named(usize, usize, usize),
  /// Parallelism alone.
  Defaults(usize),
}

impl Settings {
  fn config(self) -> ForkJoinConfig {
    let of = |parallelism| ForkJoinConfig::new(NonZeroUsize::new(parallelism).expect("positive parallelism"));
    let config = match self {
      | Self::Named(parallelism, max_pool, min_runnable) => of(parallelism)
        .with_max_pool_size(NonZeroUsize::new(max_pool).expect("positive max_pool"))
        .with_minimum_runnable(min_runnable),
      | Self::Defaults(parallelism) => of(parallelism),
    };
    config.with_keep_alive_time(LONG_KEEP_ALIVE)
  }

  /// The settings a `start*` action picked, or these when it picked none.
  fn picked(self, step: &dyn StepView) -> Self {
    match self {
      | Self::Named(parallelism, max_pool, min_runnable) => Self::Named(
        pick_opt(step, "parallelism").unwrap_or(parallelism),
        pick_opt(step, "maxPool").unwrap_or(max_pool),
        pick_opt(step, "minRunnable").unwrap_or(min_runnable),
      ),
      | Self::Defaults(_) => self,
    }
  }
}

struct Replay {
  initial: Settings,
  parallelism: usize,
  max_pool: usize,
  min_runnable: usize,
  pool: Option<Arc<ForkJoinExecutor>>,
  events: Receiver<Event>,
  sender: Sender<Event>,
  running: VecDeque<Sender<Command>>,
  blocked: VecDeque<Sender<Command>>,
  nested: VecDeque<Sender<Command>>,
  threads: BTreeSet<String>,
  ended_threads: usize,
  accepted: usize,
  completed: usize,
  panicked: usize,
  rejected: usize,
  closed: bool,
}

impl Replay {
  fn new(settings: Settings) -> Self {
    let (sender, events) = channel();
    let config = settings.config();
    Self {
      initial: settings,
      parallelism: config.parallelism().get(),
      max_pool: config.max_pool_size().get(),
      min_runnable: config.minimum_runnable(),
      pool: Some(Arc::new(ForkJoinExecutor::with_config("mbt-fj-blocking", config))),
      events,
      sender,
      running: VecDeque::new(),
      blocked: VecDeque::new(),
      nested: VecDeque::new(),
      threads: BTreeSet::new(),
      ended_threads: 0,
      accepted: 0,
      completed: 0,
      panicked: 0,
      rejected: 0,
      closed: false,
    }
  }

  fn reset(&mut self, settings: Settings) {
    let initial = self.initial;
    self.cleanup_pool();
    *self = Self::new(settings);
    self.initial = initial;
  }

  fn cleanup_pool(&mut self) {
    if let Some(pool) = self.pool.take() {
      pool.shutdown();
    }
    while let Some(cmd) = self.nested.pop_front() {
      cmd.send(Command::ExitNestedBlock).unwrap_or(());
      cmd.send(Command::ExitBlock).unwrap_or(());
      cmd.send(Command::Finish).unwrap_or(());
    }
    while let Some(cmd) = self.blocked.pop_front() {
      cmd.send(Command::ExitBlock).unwrap_or(());
      cmd.send(Command::Finish).unwrap_or(());
    }
    while let Some(cmd) = self.running.pop_front() {
      cmd.send(Command::Finish).unwrap_or(());
    }
  }

  fn waiting(&self) -> usize {
    let in_flight = self.running.len() + self.blocked.len() + self.nested.len();
    self.accepted.saturating_sub(in_flight + self.completed + self.panicked)
  }

  fn blocked_total(&self) -> usize {
    self.blocked.len() + self.nested.len()
  }

  fn pool(&self) -> Result<Arc<ForkJoinExecutor>> {
    Ok(Arc::clone(self.pool.as_ref().ok_or_else(|| io::Error::other("pool dropped"))?))
  }

  fn handle_background_event(&mut self, event: Event) {
    match event {
      | Event::Started { thread, commands } => {
        self.threads.insert(thread);
        self.running.push_back(commands);
      },
      | Event::Ended => self.ended_threads += 1,
      | Event::Forked(_)
      | Event::EnteredBlock
      | Event::EnteredNestedBlock
      | Event::ExitedNestedBlock
      | Event::ExitedBlock
      | Event::Finished
      | Event::Panicked => {},
    }
  }

  fn settle(&mut self) {
    loop {
      while let Ok(event) = self.events.try_recv() {
        self.handle_background_event(event);
      }
      let cap = effective_limit(self.parallelism, self.max_pool, self.min_runnable, self.blocked_total());
      let in_flight = self.running.len() + self.blocked_total();
      let waiting = self.waiting();
      let need_start = waiting > 0 && in_flight < cap;
      let need_exit = self.closed && in_flight == 0 && waiting == 0 && self.ended_threads < self.threads.len();
      if !need_start && !need_exit {
        break;
      }
      match self.events.recv_timeout(dilated(SETTLE_LIMIT)) {
        | Ok(event) => self.handle_background_event(event),
        | Err(_) => break,
      }
    }
  }

  fn submit_outside(&mut self) -> Result {
    let pool = self.pool()?;
    let taken = submit_task(&pool, self.sender.clone());
    if taken {
      self.accepted += 1;
    } else {
      self.rejected += 1;
    }
    Ok(())
  }

  fn enter_block(&mut self) -> Result {
    let worker = self.running.pop_front().ok_or_else(|| io::Error::other("no running worker to enterBlock"))?;
    worker.send(Command::EnterBlock)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::EnteredBlock => {
          self.blocked.push_back(worker);
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn fork_and_block(&mut self) -> Result {
    let worker = self.running.pop_front().ok_or_else(|| io::Error::other("no running worker to forkAndBlock"))?;
    worker.send(Command::ForkAndBlock(self.pool()?))?;
    let mut forked = false;
    let mut entered = false;
    while !forked || !entered {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::Forked(taken) => {
          if taken {
            self.accepted += 1;
          } else {
            self.rejected += 1;
          }
          forked = true;
        },
        | Event::EnteredBlock => {
          self.blocked.push_back(worker.clone());
          entered = true;
        },
        | other => self.handle_background_event(other),
      }
    }
    Ok(())
  }

  fn enter_nested_block(&mut self) -> Result {
    let worker = self.blocked.pop_front().ok_or_else(|| io::Error::other("no blocked worker for enterNestedBlock"))?;
    worker.send(Command::EnterNestedBlock)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::EnteredNestedBlock => {
          self.nested.push_back(worker);
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn exit_nested_block(&mut self) -> Result {
    let worker = self.nested.pop_front().ok_or_else(|| io::Error::other("no nested worker for exitNestedBlock"))?;
    worker.send(Command::ExitNestedBlock)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::ExitedNestedBlock => {
          self.blocked.push_back(worker);
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn exit_block(&mut self) -> Result {
    let worker = self.blocked.pop_front().ok_or_else(|| io::Error::other("no blocked worker for exitBlock"))?;
    worker.send(Command::ExitBlock)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::ExitedBlock => {
          self.running.push_back(worker);
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn panic_in_block(&mut self) -> Result {
    let worker = self.blocked.pop_front().ok_or_else(|| io::Error::other("no blocked worker for panicInBlock"))?;
    worker.send(Command::PanicInBlock)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::Panicked => {
          self.panicked += 1;
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn finish(&mut self) -> Result {
    let worker = self.running.pop_front().ok_or_else(|| io::Error::other("no running worker for finish"))?;
    worker.send(Command::Finish)?;
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::Finished => {
          self.completed += 1;
          return Ok(());
        },
        | other => self.handle_background_event(other),
      }
    }
  }

  fn close_pool(&mut self) -> Result {
    self.pool()?.shutdown();
    self.closed = true;
    Ok(())
  }

  fn apply(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("start") {
      self.reset(self.initial.picked(step));
    } else {
      match action {
        | "submitOutside" => self.submit_outside()?,
        | "enterBlock" => self.enter_block()?,
        | "forkAndBlock" => self.fork_and_block()?,
        | "enterNestedBlock" => self.enter_nested_block()?,
        | "exitNestedBlock" => self.exit_nested_block()?,
        | "exitBlock" => self.exit_block()?,
        | "panicInBlock" => self.panic_in_block()?,
        | "finish" => self.finish()?,
        | "closePool" => self.close_pool()?,
        | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
      }
    }
    self.settle();
    self.await_free_workers();
    Ok(())
  }

  fn is_full(&self) -> bool {
    self.pool.as_ref().is_some_and(|pool| pool.is_at_full_throttle())
  }

  /// A worker counts as active until it finds no further task, which is after
  /// its task has reported its end.
  fn await_free_workers(&self) {
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while self.running.len() < self.parallelism && self.is_full() && Instant::now() < deadline {
      thread::yield_now();
    }
  }

  fn observe(&self) -> Observed {
    let waiting = self.waiting();
    let in_flight = self.running.len() + self.blocked_total();
    Observed {
      running_count: i64::try_from(self.running.len()).expect("running fits i64"),
      blocked_count: i64::try_from(self.blocked_total()).expect("blocked fits i64"),
      nested_count: i64::try_from(self.nested.len()).expect("nested fits i64"),
      waiting_count: i64::try_from(waiting).expect("waiting fits i64"),
      completed_count: i64::try_from(self.completed).expect("completed fits i64"),
      panicked_count: i64::try_from(self.panicked).expect("panicked fits i64"),
      rejected_count: i64::try_from(self.rejected).expect("rejected fits i64"),
      closed: self.closed,
      all_threads_exited: self.closed && in_flight == 0 && waiting == 0 && self.ended_threads == self.threads.len(),
      full_throttle: self.is_full(),
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.cleanup_pool();
  }
}

#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  step: usize,
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
}

impl Watch {
  fn enter(&mut self, action: &str) -> bool {
    if action.starts_with("start") {
      (self.step, self.diverged) = (0, false);
    } else {
      self.step += 1;
    }
    action.clone_into(&mut self.action);
    !self.diverged
  }

  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged || model == real {
      return;
    }
    self.diverged = true;
    let (step, action) = (self.step, self.action.clone());
    self.found.push(Divergence { step, action, model: model.clone(), real: real.clone() });
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: ModelState::deserialize(deserializer)?.into(), watch: None })
  }
}

impl PartialEq for Watched {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    watch.borrow_mut().compare(&model.state, &real.state);
    true
  }
}

struct BlockingDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<BlockingDriver> for Watched {
  fn from_driver(driver: &BlockingDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for BlockingDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if self.watch.borrow_mut().enter(step.action_taken()) {
      self.replay.apply(step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for BlockingDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(name: &str, init: &str, step_action: &str, samples: usize, settings: Settings) -> Vec<Divergence> {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = BlockingDriver { replay: Replay::new(settings), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: name.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(step_action.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  outcome.unwrap_or_else(|error| panic!("{name} stopped the replay: {error:#}"));
  watch.take().found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_blocking_matches_quint_spec() {
  let runs = [
    ("blocking-matrix", "start", "step", POSITIVE_SAMPLES, Settings::Named(1, 3, 1)),
    ("blocking-compensating", "startCompensating", "step", POSITIVE_SAMPLES, Settings::Named(1, 3, 1)),
    ("blocking-retire", "startCompensating", "retireStep", POSITIVE_SAMPLES, Settings::Named(1, 3, 1)),
    ("blocking-disabled", "startDisabled", "step", POSITIVE_SAMPLES, Settings::Named(1, 3, 0)),
    ("blocking-two-workers", "startTwoWorkers", "step", POSITIVE_SAMPLES, Settings::Named(2, 3, 1)),
    ("blocking-defaults", "startDefaults", "compensateStep", POSITIVE_SAMPLES, Settings::Defaults(4)),
  ];
  for (name, init, step_action, samples, settings) in runs {
    let found = replay(name, init, step_action, samples, settings);
    assert!(found.is_empty(), "the executor diverged from {name} ({init}/{step_action}): {found:#?}");
  }
}

fn starves_waiting_task(model: &Observed, real: &Observed) -> bool {
  model.running_count < real.running_count && model.waiting_count > real.waiting_count
}

fn over_allocates_worker(model: &Observed, real: &Observed) -> bool {
  model.running_count > real.running_count && model.waiting_count < real.waiting_count
}

fn leaks_blocked_count(model: &Observed, real: &Observed) -> bool {
  model.blocked_count > real.blocked_count
}

fn accepts_after_close(model: &Observed, real: &Observed) -> bool {
  model.rejected_count < real.rejected_count && model.closed && real.closed
}

fn counts_blocked_as_active(model: &Observed, real: &Observed) -> bool {
  model.full_throttle && !real.full_throttle && model.blocked_count > 0
}

struct Way {
  actions: &'static [&'static str],
  differs: fn(&Observed, &Observed) -> bool,
  why: &'static str,
}

impl Way {
  fn shows(&self, divergence: &Divergence) -> bool {
    self.actions.contains(&divergence.action.as_str()) && (self.differs)(&divergence.model, &divergence.real)
  }
}

struct Mutant {
  init: &'static str,
  step_action: &'static str,
  settings: Settings,
  ways: &'static [Way],
}

impl Mutant {
  fn judge(&self, found: &[Divergence]) -> result::Result<(), String> {
    let init = self.init;
    if found.is_empty() {
      return Err(format!("the executor matched every walk of {init}"));
    }
    let Some(divergence) = found.iter().find(|divergence| !self.ways.iter().any(|way| way.shows(divergence))) else {
      return Ok(());
    };
    let whys: Vec<_> = self.ways.iter().map(|way| way.why).collect();
    Err(format!("{init} diverged in an unlisted way at step {}: {divergence:#?}\nListed: {whys:#?}", divergence.step))
  }
}

const MUTANTS: &[Mutant] = &[
  Mutant {
    init: "startNoCompensation",
    step_action: "step",
    settings: Settings::Named(1, 3, 1),
    ways: &[Way {
      actions: &["submitOutside", "enterBlock", "forkAndBlock"],
      differs: starves_waiting_task,
      why: "Without compensation, a waiting task stalls while the base worker is blocked.",
    }],
  },
  Mutant {
    init: "startUnboundedCompensation",
    step_action: "step",
    settings: Settings::Named(1, 2, 1),
    ways: &[Way {
      actions: &["submitOutside", "enterBlock", "forkAndBlock"],
      differs: over_allocates_worker,
      why: "Ignoring max_pool_size starts a worker past the configured ceiling.",
    }],
  },
  Mutant {
    init: "startIgnoreMinRunnableZero",
    step_action: "step",
    settings: Settings::Named(1, 3, 0),
    ways: &[Way {
      actions: &["submitOutside", "enterBlock", "forkAndBlock"],
      differs: over_allocates_worker,
      why: "Compensating when minimum_runnable == 0 starts a worker that must stay queued.",
    }],
  },
  Mutant {
    init: "startLeakBlockOnPanic",
    step_action: "step",
    settings: Settings::Named(1, 3, 1),
    ways: &[Way {
      actions: &["panicInBlock"],
      differs: leaks_blocked_count,
      why: "Failing to restore blocked count on panic leaves blocked_count elevated.",
    }],
  },
  Mutant {
    init: "startDoubleCountNestedBlock",
    step_action: "step",
    settings: Settings::Named(1, 3, 1),
    ways: &[Way {
      actions: &["enterNestedBlock"],
      differs: leaks_blocked_count,
      why: "Counting nested blocking twice inflates blocked_count beyond distinct blocked workers.",
    }],
  },
  Mutant {
    init: "startNoSurplusRetirement",
    step_action: "retireStep",
    settings: Settings::Named(1, 3, 1),
    ways: &[Way {
      actions: &["submitOutside", "exitBlock", "finish", "panicInBlock"],
      differs: over_allocates_worker,
      why: "Retaining the elevated compensating cap after blocking exits claims tasks above base parallelism.",
    }],
  },
  Mutant {
    init: "startAcceptAfterShutdown",
    step_action: "step",
    settings: Settings::Named(1, 3, 1),
    ways: &[Way {
      actions: &["submitOutside", "forkAndBlock"],
      differs: accepts_after_close,
      why: "Accepting a task after shutdown leaves rejected_count below the real executor.",
    }],
  },
  Mutant {
    init: "startBlockedCountsAsActive",
    step_action: "step",
    settings: Settings::Named(2, 3, 1),
    ways: &[Way {
      actions: &["submitOutside", "enterBlock", "forkAndBlock", "finish"],
      differs: counts_blocked_as_active,
      why: "Counting a blocked worker as active reports full throttle while fewer than parallelism workers run.",
    }],
  },
  Mutant {
    init: "startDefaultRunnableOfOne",
    step_action: "compensateStep",
    settings: Settings::Defaults(4),
    ways: &[Way {
      actions: &["submitOutside", "forkAndBlock"],
      differs: starves_waiting_task,
      why: "A default minimum_runnable of 1 leaves a task waiting that half of the parallelism would run.",
    }],
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_blocking_rejects_each_mutant() {
  for mutant in MUTANTS {
    let found = replay(mutant.init, mutant.init, mutant.step_action, MUTANT_SAMPLES, mutant.settings);
    mutant.judge(&found).unwrap_or_else(|message| panic!("{message}"));
  }
}
