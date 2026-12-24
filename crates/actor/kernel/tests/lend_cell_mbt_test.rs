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

//! Model-based tests that replay `specs/lend_cell.qnt` traces against a real
//! [`LendCell`] via `quint-connect` (#2535).
//!
//! Each of the model's contexts is a thread. The execution host of this test
//! stops a thread at the two calls that a waiting context makes: when it asks
//! for a signal, and when it sleeps on it. So the trace decides who comes
//! first, and a signal that is raised in between is seen. After each step the
//! driver compares what each context does and got, which signals are raised,
//! who has the value, and how often it was dropped, which the value counts
//! itself.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, fmt, io,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::sync::LendCell;
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, WakeSignal,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../bundle/specs/lend_cell.qnt";
const SEED: &str = "0x2535";
const SAMPLES: usize = 300;
const STEPS: usize = 24;
const CONTEXTS: [&str; 3] = ["A", "B", "C"];

/// How long an answer that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.unwrap_or(1.0))
}

enum Cmd {
  Lend,
  Take,
  /// Return from the call to the host that the thread is in.
  GoOn,
  GiveBack,
  Fail,
  DropTaken,
  LetGoOfTheCell,
}

enum Ack {
  FoundLent(Arc<AtomicBool>),
  Asleep,
  Got(&'static str),
  Done,
}

/// The payload that ends a thread or a reader. It is raised with
/// `resume_unwind`, which skips the panic hook.
struct Unwinding;

#[derive(Clone)]
struct Script {
  cmds: Rc<Receiver<Cmd>>,
  acks: Sender<Ack>,
}

thread_local! {
  static SCRIPT: RefCell<Option<Script>> = const { RefCell::new(None) };
}

impl Script {
  fn current() -> Self {
    SCRIPT.with_borrow(|script| script.clone()).expect("only the contexts of the model wait")
  }

  /// Tells the driver where the thread is, and stays there until it may go on.
  fn stop_at(&self, ack: Ack) {
    self.acks.send(ack).ok();
    match self.cmds.recv() {
      | Ok(Cmd::GoOn) => {},
      | Ok(_) => panic!("a context that waits takes no other step"),
      | Err(_) => panic::resume_unwind(Box::new(Unwinding)),
    }
  }
}

struct ScriptedSignal(Arc<AtomicBool>);

impl WakeSignal for ScriptedSignal {
  fn notify(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    Script::current().stop_at(Ack::Asleep);
    self.0.swap(false, Ordering::SeqCst)
  }
}

struct ScriptedHost;

impl ExecutionHost for ScriptedHost {
  fn catch(&self, body: &mut dyn FnMut()) -> result::Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    let raised = Arc::new(AtomicBool::new(false));
    Script::current().stop_at(Ack::FoundLent(Arc::clone(&raised)));
    Some(Box::new(ScriptedSignal(raised)))
  }
}

impl DeadlineTimer for ScriptedHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("the cell has no deadline")
  }
}

define_execution_host!(ScriptedHost, deadlines);

struct Value(Arc<AtomicI64>);

impl Drop for Value {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

fn read(cell: &LendCell<Value>, script: &Script) -> Ack {
  let Some(_lent) = cell.lend() else { return Ack::Got("none") };
  script.acks.send(Ack::Got("lent")).ok();
  match script.cmds.recv() {
    | Ok(Cmd::GiveBack) => Ack::Done,
    | Ok(Cmd::Fail) | Err(_) => panic::resume_unwind(Box::new(Unwinding)),
    | Ok(_) => panic!("a reader takes no other step"),
  }
}

fn serve(cell: Arc<LendCell<Value>>, script: &Script) {
  let mut cell = Some(cell);
  let held = |cell: &Option<Arc<LendCell<Value>>>| cell.clone().expect("the context holds on to the cell");
  let mut taken = None;
  while let Ok(cmd) = script.cmds.recv() {
    let ack = match cmd {
      | Cmd::Lend => match panic::catch_unwind(AssertUnwindSafe(|| read(&held(&cell), script))) {
        | Ok(ack) => ack,
        | Err(payload) if payload.is::<Unwinding>() => Ack::Done,
        | Err(payload) => panic::resume_unwind(payload),
      },
      | Cmd::Take => match held(&cell).take() {
        | Some(value) => {
          taken = Some(value);
          Ack::Got("taken")
        },
        | None => Ack::Got("none"),
      },
      | Cmd::DropTaken => {
        drop(taken.take());
        Ack::Done
      },
      | Cmd::LetGoOfTheCell => {
        drop(cell.take());
        Ack::Done
      },
      | Cmd::GoOn | Cmd::GiveBack | Cmd::Fail => panic!("the context neither waits nor reads"),
    };
    script.acks.send(ack).ok();
  }
}

struct Worker {
  cmds: Sender<Cmd>,
  acks: Receiver<Ack>,
}

impl Worker {
  // The thread is not joined: closing its command channel ends it, also in the
  // middle of a wait.
  fn spawn(cell: Arc<LendCell<Value>>) -> Self {
    let (cmds, cmd_rx) = mpsc::channel();
    let (ack_tx, acks) = mpsc::channel();
    thread::spawn(move || {
      let script = Script { cmds: Rc::new(cmd_rx), acks: ack_tx };
      SCRIPT.set(Some(script.clone()));
      serve(cell, &script);
    });
    Self { cmds, acks }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct LendCellState {
  phase: BTreeMap<String, String>,
  got: BTreeMap<String, String>,
  raised: BTreeSet<String>,
  taker: String,
  drops: i64,
  open: bool,
}

// How often a replay took the steps that the cell is for. The traces are
// random, so the replay counts only when it took them.
#[derive(Default)]
struct Reached {
  found_after_adding: AtomicUsize,
  slept_again: AtomicUsize,
  readers_failed_with_waiters: AtomicUsize,
  takers_woken: AtomicUsize,
  cells_dropped_with_the_value: AtomicUsize,
}

struct LendCellDriver {
  reached: Arc<Reached>,
  workers: BTreeMap<String, Worker>,
  signals: BTreeMap<String, Arc<AtomicBool>>,
  cell: Option<Arc<LendCell<Value>>>,
  drops: Arc<AtomicI64>,
  phase: BTreeMap<String, String>,
  got: BTreeMap<String, String>,
  taker: String,
}

fn everybody(what: &str) -> BTreeMap<String, String> {
  CONTEXTS.iter().map(|c| ((*c).to_string(), what.to_string())).collect()
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

impl LendCellDriver {
  fn new(reached: Arc<Reached>) -> Self {
    let drops = Arc::new(AtomicI64::new(0));
    let cell = Arc::new(LendCell::new(Value(Arc::clone(&drops))));
    Self {
      reached,
      workers: CONTEXTS.iter().map(|c| ((*c).to_string(), Worker::spawn(Arc::clone(&cell)))).collect(),
      signals: BTreeMap::new(),
      cell: Some(cell),
      drops,
      phase: everybody("idle"),
      got: everybody("nothing"),
      taker: String::new(),
    }
  }

  fn observe(&self) -> LendCellState {
    LendCellState {
      phase: self.phase.clone(),
      got: self.got.clone(),
      raised: self.signals.iter().filter(|(_, raised)| raised.load(Ordering::SeqCst)).map(|(c, _)| c.clone()).collect(),
      taker: self.taker.clone(),
      drops: self.drops.load(Ordering::Relaxed),
      open: self.cell.is_some(),
    }
  }

  fn count(&self, counter: fn(&Reached) -> &AtomicUsize, reached: bool) {
    counter(&self.reached).fetch_add(usize::from(reached), Ordering::Relaxed);
  }

  /// Lets the context take one step and notes where it stops.
  fn tell(&mut self, c: &str, cmd: Cmd) -> Result {
    let worker = self.workers.get(c).ok_or_else(|| mismatch(format!("the context {c} is gone")))?;
    worker.cmds.send(cmd).map_err(|_| mismatch(format!("the thread of {c} ended")))?;
    let ack = worker.acks.recv_timeout(dilated(PATIENCE)).map_err(|_| mismatch(format!("{c} gives no answer")))?;
    let phase = match ack {
      | Ack::FoundLent(raised) => {
        self.signals.insert(c.to_string(), raised);
        "foundLent"
      },
      | Ack::Asleep => "asleep",
      | Ack::Got(what) => {
        self.signals.remove(c);
        self.got.insert(c.to_string(), what.to_string());
        if what == "taken" {
          self.taker = c.to_string();
        }
        if what == "lent" {
          "reading"
        } else {
          "idle"
        }
      },
      | Ack::Done => "idle",
    };
    self.phase.insert(c.to_string(), phase.to_string());
    Ok(())
  }

  fn drop_cell(&mut self) -> Result {
    for c in CONTEXTS {
      self.tell(c, Cmd::LetGoOfTheCell)?;
    }
    let cell = self.cell.take().ok_or_else(|| mismatch("the cell is gone already".to_string()))?;
    let cell = Arc::into_inner(cell).ok_or_else(|| mismatch("a context still holds on to the cell".to_string()))?;
    let before = self.drops.load(Ordering::Relaxed);
    drop(cell);
    self.count(|reached| &reached.cells_dropped_with_the_value, self.drops.load(Ordering::Relaxed) > before);
    Ok(())
  }

  fn is(&self, c: &str, phase: &str) -> bool {
    self.phase.get(c).is_some_and(|now| now == phase)
  }

  fn step(&mut self, step: &Step) -> Result {
    let c = || -> Result<String> {
      let c = step.nondet_picks.get("c").ok_or_else(|| mismatch(format!("{} names no context", step.action_taken)))?;
      Ok(String::deserialize(c.clone())?)
    };
    match step.action_taken.as_str() {
      | init if init.starts_with("init") => *self = Self::new(Arc::clone(&self.reached)),
      | "lend" => self.tell(&c()?, Cmd::Lend)?,
      | "take" => self.tell(&c()?, Cmd::Take)?,
      | "register" => {
        self.tell(&c()?, Cmd::GoOn)?;
        self.count(|reached| &reached.found_after_adding, !self.is(&c()?, "asleep"));
      },
      | "wake" => {
        self.tell(&c()?, Cmd::GoOn)?;
        self.count(|reached| &reached.slept_again, self.is(&c()?, "asleep"));
        self.count(|reached| &reached.takers_woken, self.taker == c()?);
      },
      | "giveBack" => self.tell(&c()?, Cmd::GiveBack)?,
      | "failWhileReading" => {
        let waited_for = CONTEXTS.iter().any(|c| self.is(c, "asleep"));
        self.count(|reached| &reached.readers_failed_with_waiters, waited_for);
        self.tell(&c()?, Cmd::Fail)?;
      },
      | "dropTaken" => {
        self.tell(&c()?, Cmd::DropTaken)?;
        self.taker.clear();
      },
      | "dropCell" => self.drop_cell()?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }
}

impl State<LendCellDriver> for LendCellState {
  fn from_driver(driver: &LendCellDriver) -> Result<Self> {
    Ok(driver.observe())
  }
}

impl Driver for LendCellDriver {
  type State = LendCellState;

  fn step(&mut self, step: &Step) -> Result {
    Self::step(self, step)
  }
}

/// Replays the walks of the model that starts with `init`.
fn replay<D: Driver>(init: &str, seed: String, driver: D) -> Result {
  let config = Config {
    test_name: init.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_string()),
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  run_test(driver, config)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lend_cell_mbt() {
  let reached = Arc::new(Reached::default());
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_string());
  if let Err(error) = replay("init", seed, LendCellDriver::new(Arc::clone(&reached))) {
    panic!("{error:#}");
  }
  for (step, count) in [
    ("found the value after adding its signal", &reached.found_after_adding),
    ("slept again after a wake", &reached.slept_again),
    ("failed a reader that others waited for", &reached.readers_failed_with_waiters),
    ("woke a taker that got the value", &reached.takers_woken),
    ("dropped a cell with its value", &reached.cells_dropped_with_the_value),
  ] {
    assert!(count.load(Ordering::Relaxed) > 0, "no trace {step}");
  }
}

/// The first difference of each trace. `quint-connect` reads the traces in the
/// order of the file system, so one that stops at the first of them alone
/// would answer differently from one machine to the next.
#[derive(Default)]
struct Watch {
  /// The step that the replay takes, and its context.
  action: String,
  context: String,
  diverged: bool,
  found: Vec<Difference>,
}

/// The first step after which a trace of the model and the real cell differ.
#[derive(Debug)]
struct Difference {
  action: String,
  context: String,
  model: LendCellState,
  rust: LendCellState,
}

impl Difference {
  fn is_after(&self, actions: &[&str]) -> bool {
    actions.contains(&self.action.as_str())
  }

  /// Returns whether `change` turns the state of the model into the one of
  /// the real cell, so that they differ in nothing else.
  fn is_only(&self, change: impl FnOnce(&mut LendCellState)) -> bool {
    let mut expected = self.model.clone();
    change(&mut expected);
    expected == self.rust
  }
}

struct WatchedState {
  state: LendCellState,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl fmt::Debug for WatchedState {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.state.fmt(formatter)
  }
}

impl PartialEq for WatchedState {
  /// Notes a difference and answers that there is none, so that the replay
  /// reaches every trace.
  fn eq(&self, other: &Self) -> bool {
    let (model, rust, watch) = match (&self.watch, &other.watch) {
      | (Some(watch), _) => (&other.state, &self.state, watch),
      | (None, Some(watch)) => (&self.state, &other.state, watch),
      | (None, None) => return self.state == other.state,
    };
    let mut watch = watch.borrow_mut();
    if !watch.diverged && model != rust {
      watch.diverged = true;
      let (action, context) = (watch.action.clone(), watch.context.clone());
      watch.found.push(Difference { action, context, model: model.clone(), rust: rust.clone() });
    }
    true
  }
}

impl<'de> Deserialize<'de> for WatchedState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: LendCellState::deserialize(deserializer)?, watch: None })
  }
}

struct WatchedDriver {
  driver: LendCellDriver,
  watch: Rc<RefCell<Watch>>,
}

impl State<WatchedDriver> for WatchedState {
  fn from_driver(watched: &WatchedDriver) -> Result<Self> {
    Ok(Self { state: watched.driver.observe(), watch: Some(Rc::clone(&watched.watch)) })
  }
}

impl Driver for WatchedDriver {
  type State = WatchedState;

  fn step(&mut self, step: &Step) -> Result {
    {
      let mut watch = self.watch.borrow_mut();
      watch.diverged &= !step.action_taken.starts_with("init");
      if !watch.diverged {
        watch.action.clone_from(&step.action_taken);
        watch.context =
          step.nondet_picks.get("c").map_or_else(|| Ok(String::new()), |c| String::deserialize(c.clone()))?;
      }
    }
    // After a difference, the rest of the trace says nothing more.
    if self.watch.borrow().diverged {
      Ok(())
    } else {
      self.driver.step(step)
    }
  }
}

impl LendCellState {
  fn is(&self, c: &str, phase: &str) -> bool {
    self.phase.get(c).is_some_and(|now| now == phase)
  }

  fn got(&self, c: &str) -> &str {
    self.got.get(c).map_or("", String::as_str)
  }

  /// Whether a context took the value, and has it or has dropped it.
  fn value_was_taken(&self) -> bool {
    !self.taker.is_empty() || self.drops > 0
  }

  /// The context `c` gets the answer `got`.
  fn answer(&mut self, c: &str, got: &str) {
    self.phase.insert(c.to_string(), if got == "lent" { "reading" } else { "idle" }.to_string());
    self.got.insert(c.to_string(), got.to_string());
    if got == "taken" {
      self.taker = c.to_string();
    }
  }
}

/// A model that breaks one promise of the cell. `shows` tells whether a first
/// difference is the one that the broken promise makes: the step, the field
/// and the direction, with every other field the same.
struct Mutant {
  init: &'static str,
  shows: fn(&Difference) -> bool,
}

const MUTANTS: &[Mutant] = &[
  Mutant { init: "initWakesNobody", shows: the_real_reader_wakes_every_sleeper },
  Mutant { init: "initSleepsWithoutLooking", shows: the_real_context_finds_the_value_on_its_second_look },
  Mutant { init: "initLendsTwice", shows: the_real_context_waits_for_the_reader },
  Mutant { init: "initTakeLeavesTheValue", shows: the_real_cell_is_empty_after_a_take },
  Mutant { init: "initLeaksTheValue", shows: the_real_cell_drops_its_value },
];

fn the_real_reader_wakes_every_sleeper(first: &Difference) -> bool {
  let sleepers = CONTEXTS.iter().filter(|c| first.model.is(c, "asleep")).map(|c| (*c).to_string()).collect();
  first.is_after(&["giveBack", "failWhileReading"])
    && first.model.raised.is_empty()
    && first.is_only(|state| state.raised = sleepers)
}

fn the_real_context_finds_the_value_on_its_second_look(first: &Difference) -> bool {
  let c = &first.context;
  let answer = first.rust.got(c);
  let fits = if first.model.value_was_taken() { answer == "none" } else { ["lent", "taken"].contains(&answer) };
  first.is_after(&["register"]) && first.model.is(c, "asleep") && fits && first.is_only(|state| state.answer(c, answer))
}

fn the_real_context_waits_for_the_reader(first: &Difference) -> bool {
  let c = &first.context;
  first.is_after(&["lend", "take"])
    && first.model.is(c, "reading")
    && CONTEXTS.iter().any(|other| other != c && first.rust.is(other, "reading"))
    && first.is_only(|state| {
      state.phase.insert(c.clone(), "foundLent".to_string());
      state.got.insert(c.clone(), first.rust.got(c).to_string());
    })
}

fn the_real_cell_is_empty_after_a_take(first: &Difference) -> bool {
  let c = &first.context;
  let shows = if first.is_after(&["dropCell"]) {
    first.is_only(|state| state.drops -= 1)
  } else {
    first.is_after(&["lend", "take", "register", "wake"])
      && ["lent", "taken"].contains(&first.model.got(c))
      && first.is_only(|state| {
        state.answer(c, "none");
        state.taker.clone_from(&first.rust.taker);
      })
  };
  first.rust.value_was_taken() && shows
}

fn the_real_cell_drops_its_value(first: &Difference) -> bool {
  first.is_after(&["dropCell"]) && first.is_only(|state| state.drops += 1)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lend_cell_mbt_rejects_each_mutant() {
  for Mutant { init, shows } in MUTANTS {
    let watch = Rc::new(RefCell::new(Watch::default()));
    let watched = WatchedDriver { driver: LendCellDriver::new(Arc::new(Reached::default())), watch: Rc::clone(&watch) };

    if let Err(error) = replay(init, SEED.to_string(), watched) {
      panic!("{init} stopped the replay: {error:#}");
    }

    let found = watch.take().found;
    assert!(!found.is_empty(), "the real cell agrees with {init}");
    for first in found {
      assert!(shows(&first), "{init} differs in another way: {first:#?}");
    }
  }
}
