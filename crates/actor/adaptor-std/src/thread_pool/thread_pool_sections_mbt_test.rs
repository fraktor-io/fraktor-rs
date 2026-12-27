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

//! Replays the module `std_thread_pool_sections` of `specs/interface/std_thread_pool_contract.qnt` on the real
//! [`ThreadPoolState`], one section of its lock at a time (#2629).
//!
//! No thread runs here. The replay gives the answer of the operating system itself, so a walk may refuse any
//! thread, which `tests/std_thread_pool_mbt_test.rs` cannot do with real ones.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io,
  num::NonZeroUsize,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
  },
};

use fraktor_actor_port::{ExecutionFailure, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{Next, SubmitOutcome, Task, ThreadPoolState, KEEP_ALIVE};
use crate::{thread_numbers::OwnThreadNumbers, thread_pool::ThreadPoolConfig};

const SPEC: &str = "specs/interface/std_thread_pool_contract.qnt";
const SEED: &str = "0x2629";
const STEPS: usize = 24;

/// What a section of the lock leaves behind, as `Section` in the model.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Section {
  threads: BTreeSet<usize>,
  full: bool,
  queued: usize,
  taken: usize,
  rejected: BTreeSet<i64>,
  caller_ran: BTreeSet<i64>,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  running: BTreeSet<(usize, i64)>,
  asleep: BTreeSet<(usize, bool)>,
}

impl Section {
  /// Names what is wrong in the model, so that a control can tell the fault it expects.
  fn difference(model: &Self, real: &Self) -> &'static str {
    let differences = [
      (model.rejected.len() > real.rejected.len(), "a task goes back that the pool keeps"),
      (model.rejected.len() < real.rejected.len(), "a task stays that goes back"),
      (model.threads != real.threads, "other threads are there"),
      (!model.full && real.full, "a pool without a vacant thread is not full"),
    ];
    differences.into_iter().find_map(|(holds, name)| holds.then_some(name)).unwrap_or("not listed")
  }
}

/// Where a thread of the pool is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
  Started,
  Busy(i64),
  Asleep { timed: bool },
  Woken,
  TimedOut,
}

struct Thread {
  number: usize,
  phase: Phase,
}

/// The state of a pool, with threads that exist only here.
struct Pool {
  state: ThreadPoolState,
  /// The threads by their seat in the model.
  threads: BTreeMap<i64, Thread>,
  submitted: i64,
  taken: usize,
  /// The tasks that the pool keeps although `submit` failed.
  kept: BTreeSet<i64>,
  rejected: BTreeSet<i64>,
  caller_ran: BTreeSet<i64>,
  done: BTreeSet<i64>,
  panicked: BTreeSet<i64>,
  /// The task that ran last. Each one leaves its number here.
  ran: Arc<AtomicI64>,
}

impl Pool {
  fn new(config: ThreadPoolConfig) -> Self {
    Self {
      state: ThreadPoolState::new(config.with_keep_alive_time(KEEP_ALIVE), OwnThreadNumbers::shared()),
      threads: BTreeMap::new(),
      submitted: 0,
      taken: 0,
      kept: BTreeSet::new(),
      rejected: BTreeSet::new(),
      caller_ran: BTreeSet::new(),
      done: BTreeSet::new(),
      panicked: BTreeSet::new(),
      ran: Arc::new(AtomicI64::new(0)),
    }
  }

  fn run(&self, task: Task) -> i64 {
    task.run();
    self.ran.load(Ordering::Relaxed)
  }

  fn submit(&mut self, system_starts: bool) {
    self.submitted += 1;
    let task = self.submitted;
    let ran = Arc::clone(&self.ran);
    let runnable = Runnable::new(move || ran.store(task, Ordering::Relaxed));
    let mut started = None;
    match self.state.submit(runnable, |number| answer(system_starts, number, &mut started)) {
      | Ok(SubmitOutcome::Started) => self.add_thread(started.expect("the pool asked for the thread")),
      | Ok(SubmitOutcome::Queued) => {},
      | Ok(SubmitOutcome::RunOnCaller(back)) => {
        let ran = self.run(back);
        self.done.insert(ran);
        self.caller_ran.insert(ran);
      },
      | Err(ExecutionFailure::NoThread(_)) => {
        self.kept.insert(task);
      },
      | Err(ExecutionFailure::Rejected(refused)) => {
        let back = self.run(refused.into_task());
        self.rejected.insert(back);
        return;
      },
    }
    self.taken += 1;
  }

  fn add_thread(&mut self, number: usize) {
    let seat = (1..).find(|seat| !self.threads.contains_key(seat)).expect("a free seat");
    self.threads.insert(seat, Thread { number, phase: Phase::Started });
  }

  /// The thread in `seat` does what the pool tells it.
  fn follow(&mut self, seat: i64, next: Next) {
    let phase = match next {
      | Next::Run(task) => Phase::Busy(self.run(task)),
      | Next::Sleep(limit) => {
        assert!(limit.is_none_or(|limit| limit == KEEP_ALIVE), "a thread sleeps for the keep-alive time");
        Phase::Asleep { timed: limit.is_some() }
      },
      | Next::End => {
        self.threads.remove(&seat);
        return;
      },
    };
    self.enter(seat, phase);
  }

  fn enter(&mut self, seat: i64, phase: Phase) {
    self.threads.get_mut(&seat).expect("the seat has a thread").phase = phase;
  }

  fn look(&mut self, seat: i64) {
    let Thread { number, phase } = self.threads[&seat];
    let next = match phase {
      | Phase::Started => self.state.begin(number),
      | Phase::Woken => self.state.look(false),
      | Phase::TimedOut => self.state.look(true),
      | Phase::Busy(_) | Phase::Asleep { .. } => panic!("the thread {number} does not look: {phase:?}"),
    };
    self.follow(seat, next);
  }

  fn task_in(&self, seat: i64) -> i64 {
    let Phase::Busy(task) = self.threads[&seat].phase else { panic!("no task runs in the seat {seat}") };
    task
  }

  fn finish(&mut self, seat: i64) {
    self.done.insert(self.task_in(seat));
    let next = self.state.finish();
    self.follow(seat, next);
  }

  fn panic_in(&mut self, seat: i64, system_starts: bool) {
    self.panicked.insert(self.task_in(seat));
    self.threads.remove(&seat);
    let mut started = None;
    let answered = self.state.replace(|number| answer(system_starts, number, &mut started));
    assert_eq!(
      answered.is_err(),
      !system_starts && started.is_none() && !self.ends_alone(),
      "the answer of the system"
    );
    if let Some(number) = started {
      self.threads.insert(seat, Thread { number, phase: Phase::Started });
    }
  }

  /// Whether a thread that panics needs nobody in its place.
  fn ends_alone(&self) -> bool {
    self.state.is_shutdown() && self.state.queue.is_empty()
  }

  fn close(&mut self) {
    self.state.shut_down();
    for thread in self.threads.values_mut() {
      if matches!(thread.phase, Phase::Asleep { .. }) {
        thread.phase = Phase::Woken;
      }
    }
  }

  fn section(&self) -> Section {
    let threads = self.threads.values();
    Section {
      threads: threads.clone().map(|thread| thread.number).collect(),
      full: self.state.is_at_full_throttle(),
      queued: self.state.queue.len(),
      taken: self.taken,
      rejected: self.rejected.clone(),
      caller_ran: self.caller_ran.clone(),
      done: self.done.clone(),
      panicked: self.panicked.clone(),
      running: threads
        .clone()
        .filter_map(|thread| if let Phase::Busy(task) = thread.phase { Some((thread.number, task)) } else { None })
        .collect(),
      asleep: threads
        .filter_map(
          |thread| if let Phase::Asleep { timed } = thread.phase { Some((thread.number, timed)) } else { None },
        )
        .collect(),
    }
  }

  /// What this walk has shown of the tasks whose threads were refused.
  fn scenes(&self) -> impl Iterator<Item = &'static str> {
    let scenes = [
      ("a pool keeps two tasks", self.kept.len() > 1),
      ("a kept task ran", !self.kept.is_disjoint(&self.done)),
      (
        "a kept task outlives the shutdown",
        self.state.is_shutdown() && self.threads.is_empty() && !self.state.queue.is_empty(),
      ),
      ("a pool keeps one task and hands one back", !self.kept.is_empty() && !self.rejected.is_empty()),
    ];
    scenes.into_iter().filter_map(|(scene, shown)| shown.then_some(scene))
  }
}

/// The operating system starts the thread `number`, or refuses it.
fn answer(starts: bool, number: usize, started: &mut Option<usize>) -> io::Result<()> {
  if !starts {
    return Err(io::Error::other("no thread is left"));
  }
  *started = Some(number);
  Ok(())
}

/// The first section of a walk that the model and the real state leave in different ways.
#[derive(Debug)]
struct Divergence {
  mode: String,
  action: String,
  model: Section,
  real: Section,
}

/// What the walks of one replay have shown.
#[derive(Debug, Default)]
struct Walks {
  mode: String,
  action: String,
  /// Whether the current walk has diverged, so that the rest of it says nothing.
  diverged: bool,
  shown: BTreeSet<String>,
  found: Vec<Divergence>,
}

/// The state of the model, or that of the real pool with the walks that note how the two compare.
#[derive(Debug)]
enum Side {
  Model(Section),
  Real(Section, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Section::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Side {
  /// Notes a divergence, and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    let mut walks = walks.borrow_mut();
    if !walks.diverged && model != real {
      walks.diverged = true;
      let (mode, action) = (walks.mode.clone(), walks.action.clone());
      walks.found.push(Divergence { mode, action, model: model.clone(), real: real.clone() });
    }
    true
  }
}

struct SectionDriver {
  pool: Pool,
  walks: Rc<RefCell<Walks>>,
}

/// A value of a variant type of the model that carries nothing.
#[derive(Deserialize)]
struct Named {
  tag: String,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<Option<T>> {
  Ok(step.nondet_pick(name).map(|picked| T::deserialize(picked.clone())).transpose()?)
}

impl SectionDriver {
  /// Starts the pool of the next walk when `step` is the first one, which alone picks a core.
  fn begins(&mut self, step: &dyn StepView) -> QuintResult<bool> {
    let Some(core) = pick(step, "core")? else { return Ok(false) };
    let max_pool = pick(step, "maxPool")?.expect("the most threads");
    let queue_cap: i64 = pick(step, "queueCap")?.expect("the room of the queue");
    let core_timeout = pick(step, "coreTimeout")?.expect("whether the core may end");
    let config = ThreadPoolConfig::new(core)
      .with_max_pool_size(max_pool)
      .with_task_queue_size(usize::try_from(queue_cap).ok().and_then(NonZeroUsize::new))
      .with_allow_core_timeout(core_timeout);
    self.pool = Pool::new(config);
    let mut walks = self.walks.borrow_mut();
    walks.diverged = false;
    walks.mode = pick(step, "mode")?.map(|Named { tag }| tag).unwrap_or_default();
    Ok(true)
  }

  fn play(&mut self, action: &str, seat: i64) {
    match action {
      | "sectionSubmit" => self.pool.submit(true),
      | "sectionSubmitRefused" => self.pool.submit(false),
      | "sectionWake" => self.pool.enter(seat, Phase::Woken),
      | "sectionTimeOut" => self.pool.enter(seat, Phase::TimedOut),
      | "sectionLook" => self.pool.look(seat),
      | "sectionFinish" => self.pool.finish(seat),
      | "sectionPanic" => self.pool.panic_in(seat, true),
      | "sectionPanicRefused" => self.pool.panic_in(seat, false),
      | "sectionClose" => self.pool.close(),
      | other => panic!("unexpected action {other}"),
    }
  }
}

impl ReplayDriver for SectionDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["section"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if self.begins(step)? || self.walks.borrow().diverged {
      return Ok(());
    }
    let action = step.action_taken();
    self.play(action, pick(step, "w")?.unwrap_or_default());
    let mut walks = self.walks.borrow_mut();
    action.clone_into(&mut walks.action);
    walks.shown.insert(action.to_owned());
    walks.shown.extend(self.pool.scenes().map(str::to_owned));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SectionDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SectionDriver> for Side {
  fn from_driver(driver: &SectionDriver) -> QuintResult<Self> {
    Ok(Self::Real(driver.pool.section(), Rc::clone(&driver.walks)))
  }
}

/// Replays `samples` walks of the model that `init` starts.
fn replay(init: &str, samples: usize) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("std_thread_pool_sections".to_owned()),
      init: Some(init.to_owned()),
      step: Some("sectionStep".to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = SectionDriver { pool: Pool::new(ThreadPoolConfig::new(0)), walks: Rc::clone(&walks) };
  let ran = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  ran.unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn thread_pool_sections_match_quint_spec() {
  let walks = replay("begin", 1000);
  assert!(walks.found.is_empty(), "the pool leaves its model: {:#?}", walks.found.first());
  let expected = [
    "a kept task outlives the shutdown",
    "a kept task ran",
    "a pool keeps one task and hands one back",
    "a pool keeps two tasks",
    "sectionClose",
    "sectionFinish",
    "sectionLook",
    "sectionPanic",
    "sectionPanicRefused",
    "sectionSubmit",
    "sectionSubmitRefused",
    "sectionTimeOut",
    "sectionWake",
  ];
  assert_eq!(walks.shown.iter().map(String::as_str).collect::<Vec<_>>(), expected);
}

/// Each broken mode with the action whose refusal it answers wrongly, and what is wrong then.
const MUTANTS: [(&str, &str, &str); 3] = [
  ("HandsKeptTaskBack", "sectionSubmitRefused", "a task goes back that the pool keeps"),
  ("RefusedSeatCounts", "sectionPanicRefused", "a pool without a vacant thread is not full"),
  ("RefusedTaskWaits", "sectionSubmitRefused", "a task stays that goes back"),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn thread_pool_sections_reject_each_mutant() {
  let found = replay("beginBroken", 1000).found;
  for (mode, action, difference) in MUTANTS {
    let of_mode = || found.iter().filter(|found| found.mode == mode);
    let names = |found: &&Divergence| {
      (found.action.as_str(), Section::difference(&found.model, &found.real)) == (action, difference)
    };
    assert!(of_mode().any(|found| names(&found)), "{mode}: no walk shows that {difference}: {:#?}", of_mode().next());
    // A thread that is counted and not there shows only once no other thread is vacant.
    let other = of_mode().find(|found| mode != "RefusedSeatCounts" && !names(found));
    assert!(other.is_none(), "{mode}: a walk differs in another way: {other:#?}");
  }
}
