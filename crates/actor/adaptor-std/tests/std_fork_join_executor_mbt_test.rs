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
//! `specs/std_fork_join_executor.qnt` against a real two-thread
//! `ForkJoinExecutor`, with negative controls that name the first divergence
//! of each broken model (#118).
//!
//! Every callback the pool runs is held until the replay tells it to submit a
//! task, return, or panic. After each input the replay waits until no task
//! waits or both workers are held, which is where the model's `settle` stops.
//!
//! - Observed after every step: the task each worker runs, whether its thread
//!   replaced a panicked one, the tasks that wait, the refused submissions, and
//!   that every thread that ran a task has ended after the shutdown.
//! - Observed together at the end of a step: `signal`, `wake`, and `claim`. A
//!   lost signal or a claim out of order shows in the tasks that run.
//! - Not observable: a second signal before the first is answered
//!   (`DuplicateWake`). It wakes a worker for nothing and changes no result, so
//!   `quint test`, Apalache, and the Lean proof of `wakesPeer` cover it.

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
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/std_fork_join_executor.qnt";
const MAIN: &str = "std_fork_join_executor_replay";
const SEED: &str = "0x118";
const SAMPLES: usize = 200;
const STEPS: usize = 14;
const WORKERS: usize = 2;
/// How long the real pool gets to reach the state the model settles in.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
  /// The task each worker runs.
  running: BTreeMap<i64, i64>,
  /// The workers whose running thread replaced a panicked one.
  renewed: BTreeSet<i64>,
  waiting: i64,
  rejected: i64,
  ended: bool,
}

#[derive(Deserialize)]
struct ModelWorker {
  task: i64,
  local: Vec<i64>,
  renewed: bool,
}

#[derive(Deserialize)]
struct ModelState {
  workers: BTreeMap<i64, ModelWorker>,
  outside: Vec<i64>,
  rejected: i64,
  closed: bool,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let busy = || model.workers.iter().filter(|(_, worker)| worker.task != 0);
    let waiting = model.outside.len() + model.workers.values().map(|worker| worker.local.len()).sum::<usize>();
    Self {
      running: busy().map(|(id, worker)| (*id, worker.task)).collect(),
      renewed: busy().filter(|(_, worker)| worker.renewed).map(|(id, _)| *id).collect(),
      waiting: i64::try_from(waiting).expect("the tasks that wait fit i64"),
      rejected: model.rejected,
      ended: model.closed && busy().next().is_none(),
    }
  }
}

enum Command {
  Submit(Arc<dyn DispatcherExecutor>, i64),
  Return,
  Panic,
}

enum Event {
  Started { task: i64, thread: String, commands: Sender<Command> },
  Submitted(bool),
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

/// Hands `pool` a callback that waits for commands. Returns whether the pool
/// took it.
fn submit(pool: &dyn DispatcherExecutor, task: i64, events: Sender<Event>) -> bool {
  pool.execute(Box::new(move || hold(task, &events))).is_ok()
}

fn hold(task: i64, events: &Sender<Event>) {
  END_NOTICE.with(|notice| {
    notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
  });
  let (commands, received) = channel();
  let thread = thread::current().name().unwrap_or_default().to_owned();
  events.send(Event::Started { task, thread, commands }).unwrap_or(());
  while let Ok(command) = received.recv() {
    match command {
      | Command::Submit(pool, child) => {
        let taken = submit(&*pool, child, events.clone());
        // The replay drops the last handle, not this thread.
        drop(pool);
        events.send(Event::Submitted(taken)).unwrap_or(());
      },
      | Command::Return => return,
      // Unwinds like a panic without the hook's message.
      | Command::Panic => resume_unwind(Box::new("replayed panic")),
    }
  }
}

struct HeldTask {
  task: i64,
  thread: String,
  commands: Sender<Command>,
}

struct Replay {
  pool: Option<Arc<dyn DispatcherExecutor>>,
  events: Receiver<Event>,
  sender: Sender<Event>,
  held: BTreeMap<i64, HeldTask>,
  threads: BTreeSet<String>,
  ended_threads: usize,
  next: i64,
  started: i64,
  rejected: i64,
  closed: bool,
}

impl Replay {
  fn new() -> Self {
    let (sender, events) = channel();
    let factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(WORKERS).expect("two workers"));
    assert_eq!(factory.threads().get(), WORKERS);
    Self {
      pool: Some(Arc::from(factory.create("mbt-fork-join"))),
      events,
      sender,
      held: BTreeMap::new(),
      threads: BTreeSet::new(),
      ended_threads: 0,
      next: 1,
      started: 0,
      rejected: 0,
      closed: false,
    }
  }

  fn waiting(&self) -> i64 {
    self.next - 1 - self.started
  }

  fn pool(&self) -> Result<Arc<dyn DispatcherExecutor>> {
    Ok(Arc::clone(self.pool.as_ref().ok_or_else(|| io::Error::other("the replay dropped the pool"))?))
  }

  fn count(&mut self, taken: bool) {
    if taken {
      self.next += 1;
    } else {
      self.rejected += 1;
    }
  }

  fn submit_outside(&mut self) -> Result {
    let taken = submit(&*self.pool()?, self.next, self.sender.clone());
    self.count(taken);
    Ok(())
  }

  fn command(&self, worker: i64, command: Command) -> Result {
    let held = self.held.get(&worker).ok_or_else(|| io::Error::other(format!("worker {worker} runs no task")))?;
    held.commands.send(command)?;
    Ok(())
  }

  fn submit_inside(&mut self, worker: i64) -> Result {
    self.command(worker, Command::Submit(self.pool()?, self.next))?;
    let mut started = Vec::new();
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::Submitted(taken) => {
          self.count(taken);
          self.bind(started);
          return Ok(());
        },
        // A sleeping worker may start the child before its parent reports.
        | Event::Started { task, thread, commands } => started.push(HeldTask { task, thread, commands }),
        | Event::Ended => self.ended_threads += 1,
      }
    }
  }

  fn release(&mut self, worker: i64, command: Command) -> Result {
    self.command(worker, command)?;
    self.held.remove(&worker);
    Ok(())
  }

  /// Gives each started task to the first worker that runs none, the oldest
  /// task first, as the model signals its workers.
  fn bind(&mut self, mut tasks: Vec<HeldTask>) {
    tasks.sort_by_key(|held| held.task);
    for held in tasks {
      self.started += 1;
      self.threads.insert(held.thread.clone());
      let free = (1..).find(|worker| !self.held.contains_key(worker)).expect("a free worker number");
      self.held.insert(free, held);
    }
  }

  /// Waits until the pool is as busy as its tasks allow, and until its threads
  /// have ended once it is closed and has nothing left to run.
  fn settle(&mut self) {
    let mut started = Vec::new();
    loop {
      let running = self.held.len() + started.len();
      let waiting = usize::try_from(self.waiting()).unwrap_or(0).saturating_sub(started.len());
      let ending = self.closed && running == 0 && waiting == 0 && self.ended_threads < self.threads.len();
      if !ending && (waiting == 0 || running >= WORKERS) {
        break;
      }
      match self.events.recv_timeout(dilated(SETTLE_LIMIT)) {
        | Ok(Event::Started { task, thread, commands }) => started.push(HeldTask { task, thread, commands }),
        | Ok(Event::Ended) => self.ended_threads += 1,
        | Ok(Event::Submitted(_)) => {},
        // The state that differs from the model is reported by the caller.
        | Err(_) => break,
      }
    }
    self.bind(started);
  }

  fn close(&mut self) -> Result {
    self.pool()?.shutdown();
    self.closed = true;
    Ok(())
  }

  fn start(&mut self, held: usize) -> Result {
    *self = Self::new();
    for _ in 0..held {
      self.submit_outside()?;
      self.settle();
    }
    Ok(())
  }

  fn apply(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "hold0" => self.start(0)?,
      | "hold1" => self.start(1)?,
      | "hold2" => self.start(2)?,
      | "replaySubmit" => self.submit_outside()?,
      | "replayBurst" => {
        self.submit_outside()?;
        self.submit_outside()?;
      },
      | "fork1" => self.submit_inside(1)?,
      | "fork2" => self.submit_inside(2)?,
      | "repeat1" => self.repeat(1)?,
      | "repeat2" => self.repeat(2)?,
      | "finish1" => self.release(1, Command::Return)?,
      | "finish2" => self.release(2, Command::Return)?,
      | "panic1" => self.release(1, Command::Panic)?,
      | "panic2" => self.release(2, Command::Panic)?,
      | "replayClose" => self.close()?,
      | "replayDrop" => {
        self.pool = None;
        self.closed = true;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.settle();
    Ok(())
  }

  fn repeat(&mut self, worker: i64) -> Result {
    self.submit_inside(worker)?;
    self.release(worker, Command::Return)
  }

  fn observe(&self) -> Observed {
    let number = |thread: &str| thread.rsplit('-').next().and_then(|digits| digits.parse::<usize>().ok());
    Observed {
      running: self.held.iter().map(|(worker, held)| (*worker, held.task)).collect(),
      renewed: (self.held.iter())
        .filter(|(_, held)| number(&held.thread) > Some(WORKERS))
        .map(|(worker, _)| *worker)
        .collect(),
      waiting: self.waiting(),
      rejected: self.rejected,
      ended: self.closed && self.held.is_empty() && self.ended_threads == self.threads.len(),
    }
  }
}

/// The first state in which the model and the pool differ.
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
  first: Option<Divergence>,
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
    if let Some(watch) = real.watch.as_ref().filter(|_| model.state != real.state) {
      let mut watch = watch.borrow_mut();
      let (step, action) = (watch.step, watch.action.clone());
      let (model, real) = (model.state.clone(), real.state.clone());
      watch.first.get_or_insert(Divergence { step, action, model, real });
    }
    model.state == real.state
  }
}

struct ForkJoinDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<ForkJoinDriver> for Watched {
  fn from_driver(driver: &ForkJoinDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl Driver for ForkJoinDriver {
  type State = Watched;

  fn step(&mut self, step: &Step) -> Result {
    {
      let mut watch = self.watch.borrow_mut();
      watch.step = if step.action_taken.starts_with("hold") { 0 } else { watch.step + 1 };
      watch.action.clone_from(&step.action_taken);
    }
    self.replay.apply(step)
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["s"], ..DriverConfig::default() }
  }
}

/// Replays the traces of the model from `init` with `step`. Returns the first
/// divergence, if there is one.
fn replay(name: &str, init: &str, step: &str) -> Option<Divergence> {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = ForkJoinDriver { replay: Replay::new(), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: name.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  let outcome = run_test(driver, config);
  let first = watch.borrow().first.clone();
  match (outcome, first) {
    | (Ok(()), None) => None,
    | (Err(_), Some(divergence)) => Some(divergence),
    | (outcome, first) => panic!("{name} ended with {outcome:?} and the divergence {first:?}"),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_executor_matches_quint_spec() {
  for step in ["replayStep", "replayBusyStep", "replayPanicStep"] {
    if let Some(divergence) = replay(step, "start", step) {
      panic!("the executor left the model of {step} at step {}: {divergence:#?}", divergence.step);
    }
  }
}

/// The one worker whose task differs runs a younger task in the model.
fn runs_a_younger_task(model: &Observed, real: &Observed) -> bool {
  model.running.keys().eq(real.running.keys())
    && model.running.iter().zip(&real.running).any(|((_, model), (_, real))| model > real)
}

/// The model leaves one more task waiting, beside a worker that could run it.
fn strands_a_task(model: &Observed, real: &Observed) -> bool {
  model.waiting == real.waiting + 1 && model.running.len() + 1 == real.running.len()
}

/// The model never uses the panicked worker 1 again: a task it left waits, or
/// the other worker runs what the replacement runs in the pool.
fn misses_the_replacement(model: &Observed, real: &Observed) -> bool {
  let moved = model.waiting == real.waiting && model.running.values().eq(real.running.values());
  !model.running.contains_key(&1) && real.running.contains_key(&1) && (strands_a_task(model, real) || moved)
}

fn loses_waiting_tasks(model: &Observed, real: &Observed) -> bool {
  model.waiting < real.waiting && model.running == real.running
}

fn takes_a_late_task(model: &Observed, real: &Observed) -> bool {
  model.rejected < real.rejected
}

struct Mutant {
  init: &'static str,
  step: &'static str,
  /// The actions that may show the divergence first.
  actions: &'static [&'static str],
  differs: fn(&Observed, &Observed) -> bool,
}

const CLAIMS: &[&str] = &["repeat1", "repeat2", "finish1", "finish2", "panic1", "panic2"];
const SUBMISSIONS: &[&str] = &["replaySubmit", "replayBurst", "fork1", "fork2", "repeat1", "repeat2"];

const MUTANTS: &[Mutant] = &[
  Mutant { init: "startLifo", step: "replayStep", actions: CLAIMS, differs: runs_a_younger_task },
  Mutant { init: "startMissLocalWake", step: "replayStep", actions: &["fork1", "fork2"], differs: strands_a_task },
  Mutant { init: "startNoHandOn", step: "replayStep", actions: &["replayBurst"], differs: strands_a_task },
  Mutant {
    init: "startIgnoreCap",
    step: "replayBusyStep",
    actions: &["repeat1", "finish1"],
    differs: runs_a_younger_task,
  },
  Mutant {
    init: "startIgnorePeers",
    step: "replayBusyStep",
    actions: &["repeat1", "finish1"],
    differs: runs_a_younger_task,
  },
  Mutant {
    init: "startDiscard",
    step: "replayStep",
    actions: &["replayClose", "replayDrop"],
    differs: loses_waiting_tasks,
  },
  Mutant { init: "startAcceptLate", step: "replayStep", actions: SUBMISSIONS, differs: takes_a_late_task },
  Mutant { init: "startLeaveEarly", step: "replayStep", actions: CLAIMS, differs: strands_a_task },
  Mutant {
    init: "startAbandon",
    step: "replayPanicStep",
    actions: &["panic1", "replaySubmit", "fork1"],
    differs: misses_the_replacement,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_executor_rejects_each_mutant() {
  for mutant in MUTANTS {
    let divergence =
      replay(mutant.init, mutant.init, mutant.step).unwrap_or_else(|| panic!("the executor matched {}", mutant.init));
    assert!(
      mutant.actions.contains(&divergence.action.as_str()) && (mutant.differs)(&divergence.model, &divergence.real),
      "{} left the executor in an unexpected way at step {}: {divergence:#?}",
      mutant.init,
      divergence.step,
    );
  }
}
