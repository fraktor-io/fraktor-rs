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

//! 1:1 `quint-connect` replay of `specs/impl/std_thread_life_impl.qnt` on
//! `StdExecutionHost` (#2882). Every thread of a walk is a real one. It stops in its body
//! and in two destructors of its own, and asks there. After every step another thread
//! asks the host about both.
//!
//! One destructor is registered before the thread has a name and one after its body, so
//! the drop of the host's thread-local value comes between the two.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  fmt, io, mem,
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  thread_local,
  time::Duration,
};

use fraktor_actor_adaptor_std::StdExecutionHost;
use fraktor_actor_port::ExecutionHost;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/impl/std_thread_life_impl.qnt";
const MAIN: &str = "std_thread_life_impl";
const SEED: &str = "0x2882";
const SAMPLES: usize = 40;
const STEPS: usize = 25;
const WAIT: Duration = Duration::from_secs(5);

/// The threads of the model.
const THREADS: [i64; 2] = [1, 2];

enum Order {
  Ask,
  GoOn,
}

#[derive(Debug, PartialEq)]
enum Event {
  /// The thread waits for orders in its body or in one of its destructors.
  Waits,
  Named(Option<usize>),
}

/// The thread's end of its line to the driver.
struct Line {
  orders: Mutex<Receiver<Order>>,
  events: Sender<Event>,
}

impl Line {
  /// Answers until the driver lets the thread go on, or has gone itself.
  fn serve(&self) {
    self.events.send(Event::Waits).unwrap_or(());
    while let Ok(Order::Ask) = self.orders.lock().expect("one user at a time").recv() {
      self.events.send(Event::Named(StdExecutionHost.context_id())).unwrap_or(());
    }
  }
}

/// Serves once more when the thread-local value that holds it drops.
struct AtTheEnd(Arc<Line>);

impl Drop for AtTheEnd {
  fn drop(&mut self) {
    self.0.serve();
  }
}

thread_local! {
  static ARMED_EARLY: Cell<Option<AtTheEnd>> = const { Cell::new(None) };
  static ARMED_LATE: Cell<Option<AtTheEnd>> = const { Cell::new(None) };
}

struct RealThread {
  orders: Sender<Order>,
  events: Receiver<Event>,
  handle: JoinHandle<()>,
}

impl RealThread {
  fn spawn() -> Self {
    let (orders, taken) = channel();
    let (told, events) = channel();
    let line = Arc::new(Line { orders: Mutex::new(taken), events: told });
    let handle = thread::spawn(move || {
      ARMED_EARLY.set(Some(AtTheEnd(Arc::clone(&line))));
      line.serve();
      ARMED_LATE.set(Some(AtTheEnd(line)));
    });
    let thread = Self { orders, events, handle };
    thread.waits();
    thread
  }

  fn next_event(&self) -> Event {
    self.events.recv_timeout(dilated(WAIT)).expect("the thread answers")
  }

  fn waits(&self) {
    assert_eq!(self.next_event(), Event::Waits);
  }

  fn ask(&self) -> usize {
    self.orders.send(Order::Ask).expect("the thread waits for orders");
    match self.next_event() {
      | Event::Named(name) => name.expect("a std thread has a context"),
      | Event::Waits => panic!("the thread went on without an order"),
    }
  }

  /// Lets the thread go on to its next destructor.
  fn go_on(&self) {
    self.orders.send(Order::GoOn).expect("the thread waits for orders");
    self.waits();
  }

  /// Hangs up, so the thread runs to its end wherever it waits.
  fn finish(self) {
    let Self { orders, events, handle } = self;
    drop(orders);
    handle.join().expect("the thread ends");
    drop(events);
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
  Unknown,
  Live,
  Departed,
}

/// What anybody can see of a thread. A name is its place among the names of the walk, and
/// 0 stands for a thread without one.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
  name: usize,
  answer: Answer,
}

type Observed = BTreeMap<i64, Seen>;

#[derive(Default)]
struct World {
  running: BTreeMap<i64, RealThread>,
  /// The latest name that each thread got from the host.
  names: BTreeMap<i64, usize>,
  /// Every name of the walk, in the order in which the threads got them.
  given: Vec<usize>,
}

impl World {
  fn running(&self, thread: i64) -> result::Result<&RealThread, io::Error> {
    self.running.get(&thread).ok_or_else(|| io::Error::other(format!("thread {thread} does not run")))
  }

  fn apply(&mut self, action: &str, thread: i64) -> Result {
    match action {
      | "spawn" => drop(self.running.insert(thread, RealThread::spawn())),
      | "ask" | "mutantAskStaysUnlisted" | "mutantAskRevives" => {
        let name = self.running(thread)?.ask();
        self.names.insert(thread, name);
        if !self.given.contains(&name) {
          self.given.push(name);
        }
      },
      | "close" | "dropLife" | "mutantDropLifeKeepsTheName" => self.running(thread)?.go_on(),
      | "end" | "mutantEndKeepsTheName" => {
        self.running(thread)?;
        self.running.remove(&thread).into_iter().for_each(RealThread::finish);
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
    Ok(())
  }

  fn observed(&self) -> Observed {
    let look = |thread: i64| {
      let name = self.names.get(&thread).copied();
      let place = name.and_then(|name| self.given.iter().position(|given| *given == name));
      // The host never names a thread 0, so it knows nothing about that number.
      let answer = match StdExecutionHost.is_context_live(name.unwrap_or(0)) {
        | None => Answer::Unknown,
        | Some(true) => Answer::Live,
        | Some(false) => Answer::Departed,
      };
      (thread, Seen { name: place.map_or(0, |place| place + 1), answer })
    };
    THREADS.map(look).into_iter().collect()
  }
}

impl Drop for World {
  fn drop(&mut self) {
    mem::take(&mut self.running).into_values().for_each(RealThread::finish);
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  thread: i64,
  model: Observed,
  real: Observed,
}

#[derive(Default)]
struct Walks {
  current: Option<World>,
  action: String,
  thread: i64,
  started: usize,
  compared: BTreeSet<String>,
  /// How often a destructor asked after the name had left the set.
  asked_at_the_end: usize,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.action = action.to_owned();
    if matches!(action, "init" | "start") {
      self.started += 1;
      self.current = Some(World::default());
      return Ok(());
    }
    let picked = step.nondet_pick("t").ok_or_else(|| io::Error::other(format!("{action} names no thread")))?;
    self.thread = i64::deserialize(picked.clone())?;
    match &mut self.current {
      | Some(world) => world.apply(action, self.thread),
      | None => Ok(()),
    }
  }

  fn compare(&mut self, model: &Model) {
    let Some(world) = &self.current else { return };
    let real = world.observed();
    let model = model.observed();
    self.compared.insert(self.action.clone());
    self.asked_at_the_end += usize::from(self.action == "ask" && real[&self.thread].answer == Answer::Departed);
    if real != model {
      self.current = None;
      let action = mem::take(&mut self.action);
      self.divergences.push(Divergence { action, thread: self.thread, model, real });
    }
  }
}

#[derive(Clone, Debug, Deserialize)]
struct ModelThread {
  name: usize,
}

#[derive(Clone, Debug, Deserialize)]
struct Model {
  threads: BTreeMap<i64, ModelThread>,
  live: BTreeSet<usize>,
}

impl Model {
  fn observed(&self) -> Observed {
    let look = |(&thread, &ModelThread { name }): (&i64, &ModelThread)| {
      let answer = match name {
        | 0 => Answer::Unknown,
        | _ if self.live.contains(&name) => Answer::Live,
        | _ => Answer::Departed,
      };
      (thread, Seen { name, answer })
    };
    self.threads.iter().map(look).collect()
  }
}

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Model),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Model,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

struct LifeDriver(Rc<RefCell<Walks>>);

impl State<LifeDriver> for Compared {
  fn from_driver(driver: &LifeDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for LifeDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LifeDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = LifeDriver(Rc::clone(&walks));
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

/// Replays the walks of a broken host and gives where the real one left them.
fn replay_mutant(step: &str) -> Vec<Divergence> {
  let divergences = replay(step).divergences;
  assert!(!divergences.is_empty(), "the host must leave {step}");
  divergences
}

/// The model and the host differ at `action`, in the answer about the thread that took it
/// and in nothing else.
fn leaves_at(divergences: &[Divergence], action: &str, model_answer: Answer, real_answer: Answer) {
  for Divergence { action: found, thread, model, real } in divergences {
    let answers = (found.as_str(), model[thread].answer, real[thread].answer);
    assert_eq!(answers, (action, model_answer, real_answer), "the answer after {action}");
    for other in THREADS {
      assert_eq!(model[&other].name, real[&other].name, "the names after {action}");
      assert!(other == *thread || model[&other] == real[&other], "the other thread after {action}");
    }
  }
}

#[test]
#[ignore = "requires Quint CLI; run via mbt-replays/std-thread-life.json"]
fn std_thread_life_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the host left the model: {:#?}", walks.divergences);
  let expected = ["ask", "close", "dropLife", "end", "rest", "spawn", "start"];
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), expected);
  assert!(walks.asked_at_the_end > 0, "a walk asks from a destructor after the name has left the set");
}

#[test]
#[ignore = "requires Quint CLI; run via mbt-replays/std-thread-life-mutants.json"]
fn std_thread_life_rejects_each_mutant() {
  let keeps_at_the_drop = replay_mutant("mutantStepDropLifeKeepsTheName");
  leaves_at(&keeps_at_the_drop, "mutantDropLifeKeepsTheName", Answer::Live, Answer::Departed);
  let keeps_at_the_end = replay_mutant("mutantStepEndKeepsTheName");
  leaves_at(&keeps_at_the_end, "mutantEndKeepsTheName", Answer::Live, Answer::Departed);
  let stays_unlisted = replay_mutant("mutantStepAskStaysUnlisted");
  leaves_at(&stays_unlisted, "mutantAskStaysUnlisted", Answer::Departed, Answer::Live);
  let revives = replay_mutant("mutantStepAskRevives");
  leaves_at(&revives, "mutantAskRevives", Answer::Live, Answer::Departed);
}
