// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/actor-typed/kernel/specs/boundary/typed_timer_key_reentrancy_boundary.qnt on the
//! timers of a typed actor that runs on a thread pool (#3916).
//!
//! `Eq` of the timer keys holds the run of the actor at the first comparison of each lookup. The
//! replay then has it call the same timers, or lets it answer. Only the clock of the scheduler is
//! moved by hand. A run that does not come to rest in time shows as `Hangs`.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt,
  hash::{Hash, Hasher},
  io, mem,
  rc::Rc,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ManualRuntimeSetup};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  timer::{TimerKey, TimerScheduler},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestKitSettings;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use crate::worker_pool::WorkerPool;

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_timer_key_reentrancy_boundary.qnt";
const MAIN: &str = "typed_timer_key_reentrancy_boundary";
const SEED: &str = "0x3916";
/// The random walks of the replay, and the steps of each.
const WALKS: (usize, usize) = (100, 9);

const DELAY: Duration = Duration::from_millis(100);
const TICK: Duration = Duration::from_millis(10);
/// Every timer comes due in this time, however the wheel rounds.
const TICKS_OF_AN_ELAPSE: usize = 20;

const KEYS: [&str; 2] = ["First", "Second"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
  Rests,
  Comparing,
  Hangs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Active,
  Inactive,
}

/// What the replay sees: whether the run stands in `Eq`, which keys have a timer, the last answer,
/// how many calls of `Eq` have returned, and the messages of the timers.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  phase: Phase,
  active: [bool; 2],
  answer: Answer,
  returned: u32,
  heard: Vec<u32>,
}

impl Default for Observed {
  fn default() -> Self {
    Self { phase: Phase::Rests, active: [false; 2], answer: Answer::NotAsked, returned: 0, heard: Vec::new() }
  }
}

/// A value of a sum type of the spec, by its name.
#[derive(Deserialize)]
struct Tagged {
  tag: String,
}

#[derive(Deserialize)]
struct SpecTimer {
  key: Tagged,
}

#[derive(Deserialize)]
struct SpecContract {
  timers: Vec<SpecTimer>,
  returned: u32,
  heard: Vec<u32>,
}

#[derive(Deserialize)]
struct SpecState {
  phase: Tagged,
  answer: Answer,
  seen: SpecContract,
}

#[derive(Deserialize)]
struct SpecVariables {
  state: SpecState,
}

impl From<SpecVariables> for Observed {
  fn from(SpecVariables { state }: SpecVariables) -> Self {
    let phase = match state.phase.tag.as_str() {
      | "Rests" => Phase::Rests,
      | "Comparing" => Phase::Comparing,
      | "Hangs" => Phase::Hangs,
      | other => panic!("the spec has no phase `{other}`"),
    };
    let active = KEYS.map(|key| state.seen.timers.iter().any(|timer| timer.key.tag == key));
    Self { phase, active, answer: state.answer, returned: state.seen.returned, heard: state.seen.heard }
  }
}

/// A call to the timers. A start has the number of its timer.
#[derive(Clone, Copy, Debug)]
enum Call {
  Start(&'static str, u32),
  Cancel(&'static str),
  Ask(&'static str),
}

#[derive(Clone, Debug)]
enum Command {
  Use(Call),
  Due(u32),
}

/// What the actor, `Eq` of the keys and the replay share.
#[derive(Default)]
struct Shared {
  timers: Option<TimerScheduler<Command>>,
  seen: Observed,
  /// What `Eq` calls when the replay lets it go on, or nothing when it is to answer.
  next: Option<Call>,
  /// `Eq` compares inside a call that it made itself.
  inside: bool,
  /// The actor handles a command, whose lookup has been held already or not.
  command: Option<bool>,
  /// The messages of ended timers whose lookup has been held.
  discarded: BTreeSet<u32>,
}

#[derive(Clone)]
struct Journal {
  shared: Arc<Mutex<Shared>>,
  pool: WorkerPool,
}

impl Journal {
  fn with<R>(&self, change: impl FnOnce(&mut Shared) -> R) -> R {
    change(&mut self.shared.lock().unwrap_or_else(PoisonError::into_inner))
  }

  fn key(&self, name: &'static str, number: u32) -> TimerKey {
    TimerKey::new(HeldKey { name, number, journal: self.clone() })
  }

  /// Makes `call`, and looks at the timers behind it.
  fn make(&self, call: Call) {
    let timers = self.with(|shared| shared.timers.clone()).expect("the actor has started");
    match call {
      | Call::Start(key, number) => timers
        .start_single_timer(self.key(key, number), Command::Due(number), DELAY)
        .expect("the scheduler takes the timer"),
      | Call::Cancel(key) => timers.cancel(self.key(key, 0)),
      | Call::Ask(key) => {
        let answer = if timers.is_timer_active(self.key(key, 0)) { Answer::Active } else { Answer::Inactive };
        self.with(|shared| shared.seen.answer = answer);
      },
    }
    self.look(&timers);
  }

  fn look(&self, timers: &TimerScheduler<Command>) {
    let before = self.with(|shared| mem::replace(&mut shared.inside, true));
    let active = KEYS.map(|key| timers.is_timer_active(self.key(key, 0)));
    self.with(|shared| {
      shared.inside = before;
      shared.seen.active = active;
    });
  }

  /// Whether a comparison with the key of `number` is the first one of a lookup of the actor.
  fn begins_a_lookup(&self, number: u32) -> bool {
    self.with(|shared| match &mut shared.command {
      | _ if shared.inside => false,
      | Some(held) => !mem::replace(held, true),
      | None => shared.discarded.insert(number),
    })
  }

  /// Holds the run of the actor, and makes the calls of the replay until it lets `Eq` answer.
  fn hold(&self) {
    loop {
      self.with(|shared| shared.seen.phase = Phase::Comparing);
      self.pool.hold_run();
      let Some(call) = self.with(|shared| shared.next.take()) else {
        self.with(|shared| shared.seen.phase = Phase::Rests);
        return;
      };
      self.with(|shared| shared.inside = true);
      self.make(call);
      self.with(|shared| {
        shared.inside = false;
        shared.seen.returned += 1;
      });
    }
  }

  fn behavior(self) -> Behavior<Command> {
    Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
      self.with(|shared| shared.timers = Some(timers.clone()));
      let journal = self.clone();
      Behaviors::receive_message(move |command: Command| {
        match command {
          | Command::Use(call) => {
            journal.with(|shared| shared.command = Some(false));
            journal.make(call);
            journal.with(|shared| shared.command = None);
          },
          | Command::Due(number) => {
            journal.with(|shared| shared.seen.heard.push(number));
            journal.look(&timers);
          },
        }
        Behaviors::same()
      })
    })
  }
}

/// A key that is equal to a key of the same name. `number` is the one of its timer, or 0 when no start
/// made the key.
struct HeldKey {
  name: &'static str,
  number: u32,
  journal: Journal,
}

impl PartialEq for HeldKey {
  /// The timers compare the key of a timer with the key that is looked up. A timer that is compared
  /// with itself is no lookup of an older one.
  fn eq(&self, wanted: &Self) -> bool {
    if self.number != wanted.number && self.journal.begins_a_lookup(wanted.number) {
      self.journal.hold();
    }
    self.name == wanted.name
  }
}

impl Eq for HeldKey {}

impl Hash for HeldKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.name.hash(state);
  }
}

impl fmt::Debug for HeldKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

struct Running {
  system: ActorSystem<Command>,
  clock: Arc<HandClock>,
  journal: Journal,
  /// The number of the next timer.
  number: u32,
}

impl Running {
  fn start() -> Self {
    let pool = WorkerPool::new_open(WorkerPool::thread_pool_factory());
    let clock = Arc::new(HandClock::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(silent);
    // The scheduler has no thread, so only `elapse` moves it.
    let setup = setup.with_setup(dispatchers).and(ManualRuntimeSetup::with_clock(clock.clone()));
    let journal = Journal { shared: Arc::default(), pool };
    let guardian = journal.clone().behavior();
    let system = ActorSystem::create_with_setup(guardian, "TypedTimerKeyReentrancy", setup).expect("the system starts");
    let running = Self { system, clock, journal, number: 1 };
    running.rest();
    running
  }

  /// Waits until the actor has nothing to do, or stands in `Eq`.
  fn rest(&self) {
    let limit = TestKitSettings::new().dilated(Duration::from_secs(5));
    if !self.journal.pool.wait_rest(limit) {
      self.journal.with(|shared| shared.seen.phase = Phase::Hangs);
    }
  }

  fn hangs(&self) -> bool {
    self.journal.with(|shared| shared.seen.phase == Phase::Hangs)
  }

  fn command(&self, call: Call) {
    self.system.tell(Command::Use(call));
    self.rest();
  }

  /// Lets `Eq` make `call`, or answer.
  fn go_on(&self, call: Option<Call>) -> Result {
    self.journal.with(|shared| shared.next = call);
    if !self.journal.pool.release_held_run() {
      return Err(io::Error::other("no key is being compared").into());
    }
    self.rest();
    Ok(())
  }

  fn elapse(&self) {
    for _ in 0..TICKS_OF_AN_ELAPSE {
      self.clock.0.fetch_add(u64::try_from(TICK.as_nanos()).expect("a tick is short"), Ordering::Relaxed);
      while let TickOutcome::Advanced = self.system.classic().advance_scheduler_tick() {}
    }
    self.rest();
  }

  /// The call that the action `name` stands for, or `None` for an action of another kind.
  fn call_of(&mut self, name: &str) -> Option<Call> {
    let key = KEYS.into_iter().find(|key| name.ends_with(key))?;
    let call = name.strip_suffix(key)?;
    match call.strip_prefix("reenter").unwrap_or(call) {
      | "start" | "Start" => {
        self.number += 1;
        Some(Call::Start(key, self.number - 1))
      },
      | "cancel" | "Cancel" => Some(Call::Cancel(key)),
      | "ask" | "Ask" => Some(Call::Ask(key)),
      | _ => None,
    }
  }

  fn take(&mut self, action: &str) -> Result {
    match action {
      | "elapse" | "elapseMeanwhile" => self.elapse(),
      // The real system does here what the correct step does.
      | "finish" | "mutantStartKeepsInnerTimer" | "mutantCancelKeepsInnerTimer" | "mutantAnswerSeesInnerCalls" => {
        self.go_on(None)?;
      },
      | "mutantReentrantCallHangs" => self.go_on(Some(Call::Ask(KEYS[0])))?,
      | other => match self.call_of(other) {
        | Some(call) if other.starts_with("reenter") => self.go_on(Some(call))?,
        | Some(call) => self.command(call),
        | None => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
      },
    }
    Ok(())
  }
}

impl Drop for Running {
  fn drop(&mut self) {
    // A run that waits for itself never ends, and its system neither.
    if self.hangs() {
      return;
    }
    self.journal.pool.end_holds();
    let limit = TestKitSettings::new().dilated(Duration::from_secs(5));
    drop(self.system.terminate().try_await_result(limit));
    // The timers hold the keys, and the keys the timers.
    drop(self.journal.with(|shared| shared.timers.take()));
  }
}

/// The first step of a walk after which the timers are not as in the spec.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Parting {
  step: usize,
  action: String,
  spec: Observed,
  system: Observed,
}

/// What the walks of a replay did.
#[derive(Debug, Default)]
struct Verdict {
  actions: BTreeSet<String>,
  partings: Vec<Parting>,
  step: usize,
  action: String,
  parted: bool,
}

type SharedVerdict = Rc<RefCell<Verdict>>;

/// Plays each walk up to its first parting, and goes on with the next one.
#[derive(Default)]
struct Timers {
  running: Option<Running>,
  verdict: SharedVerdict,
}

#[derive(Debug)]
struct Judged {
  seen: Observed,
  verdict: Option<SharedVerdict>,
}

impl<'de> Deserialize<'de> for Judged {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
    SpecVariables::deserialize(deserializer).map(|spec| Self { seen: spec.into(), verdict: None })
  }
}

impl PartialEq for Judged {
  /// Notes a parting and reports agreement, so that the runner goes on.
  fn eq(&self, other: &Self) -> bool {
    let (spec, system) = if self.verdict.is_none() { (self, other) } else { (other, self) };
    let mut verdict = system.verdict.as_ref().expect("one side is the system").borrow_mut();
    if !verdict.parted && spec.seen != system.seen {
      let (step, action) = (verdict.step, verdict.action.clone());
      verdict.partings.push(Parting { step, action, spec: spec.seen.clone(), system: system.seen.clone() });
      verdict.parted = true;
    }
    true
  }
}

impl State<Timers> for Judged {
  fn from_driver(driver: &Timers) -> Result<Self> {
    let running = driver.running.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    let seen = running.journal.with(|shared| shared.seen.clone());
    Ok(Self { seen, verdict: Some(driver.verdict.clone()) })
  }
}

impl ReplayDriver for Timers {
  type State = Judged;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      if self.running.as_ref().is_some_and(Running::hangs) {
        return Err(io::Error::other("the last walk left a run that waits for itself").into());
      }
      self.running = Some(Running::start());
      let mut verdict = self.verdict.borrow_mut();
      verdict.step = 0;
      verdict.parted = false;
      verdict.action = action.to_owned();
      return Ok(());
    }
    if self.verdict.borrow().parted {
      return Ok(());
    }
    {
      let mut verdict = self.verdict.borrow_mut();
      verdict.step += 1;
      verdict.action = action.to_owned();
      verdict.actions.insert(action.to_owned());
    }
    self.running.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.take(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Timers {
  type State = Judged;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn finish(verdict: &SharedVerdict, outcome: Result) -> Verdict {
  let verdict = verdict.take();
  if let Err(error) = outcome {
    panic!("the replay stopped at `{}`: {error:#}\npartings: {:#?}", verdict.action, verdict.partings);
  }
  verdict
}

/// Replays `samples` walks of `steps` steps each, which `step` of the spec chooses.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> Verdict {
  let timers = Timers::default();
  let verdict = timers.verdict.clone();
  let config = Config {
    test_name: format!("typed_timer_key_reentrancy {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, timers)
  } else {
    run_test(timers, config)
  };
  finish(&verdict, outcome)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", WALKS, mode);
  assert_eq!(walks.partings, [], "the timers part from the spec");
  let expected = [
    "askFirst",
    "askSecond",
    "cancelFirst",
    "cancelSecond",
    "elapse",
    "elapseMeanwhile",
    "finish",
    "reenterAskFirst",
    "reenterAskSecond",
    "reenterCancelFirst",
    "reenterCancelSecond",
    "reenterStartFirst",
    "reenterStartSecond",
    "startFirst",
    "startSecond",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken step parts from the timers in the one place where its rule shows.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let comparing = Observed { phase: Phase::Comparing, active: [true, false], ..Observed::default() };
  let resting = Observed { phase: Phase::Rests, returned: 1, ..comparing.clone() };
  for (walk, step, action, spec, system) in [
    (
      "mutantStepReentrantCallHangs",
      3,
      "mutantReentrantCallHangs",
      Observed { phase: Phase::Hangs, ..comparing.clone() },
      Observed { answer: Answer::Active, returned: 1, ..comparing },
    ),
    // Both timers have the same key, so the second one shows when they come due.
    (
      "mutantStepStartKeepsInnerTimer",
      5,
      "elapse",
      Observed { active: [false; 2], heard: vec![3, 2], ..resting.clone() },
      Observed { active: [false; 2], heard: vec![2], ..resting.clone() },
    ),
    (
      "mutantStepCancelKeepsInnerTimer",
      4,
      "mutantCancelKeepsInnerTimer",
      resting.clone(),
      Observed { active: [false; 2], ..resting.clone() },
    ),
    (
      "mutantStepAnswerSeesInnerCalls",
      4,
      "mutantAnswerSeesInnerCalls",
      Observed { active: [false; 2], answer: Answer::Inactive, ..resting.clone() },
      Observed { active: [false; 2], answer: Answer::Active, ..resting },
    ),
  ] {
    let expected = Parting { step, action: action.to_owned(), spec, system };
    assert_eq!(replay(walk, (1, step), mode).partings, [expected], "`{walk}` parts where its rule is broken");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timer_key_reentrancy_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timer_key_reentrancy_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn typed_timer_key_reentrancy_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_timer_key_reentrancy_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
