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

//! Replays the walks of `specs/thread_names.qnt` on real actor systems (#2399).
//!
//! The platform of each system stands between the factory of the system and the
//! threads of the standard library. It holds a request until the walk decides it,
//! and a thread until the walk lets its task begin. A thread that no user of the
//! walk has asked for is the scheduler's. Nothing holds it back, but a walk may
//! begin with its refusal, and then the start of the system fails.
//!
//! The walks leave out the pools, whose threads still have numbers of their own:
//! `docs/pekko-differences/2399-thread-numbers.yaml`.

use std::{
  any::Any,
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet, VecDeque},
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex},
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::StdThreadSpawner;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
  },
  dispatch::thread_pool_builder::MonitorableThreadFactory,
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{
  thread::{NoThread, ThreadFactory, ThreadSpawner},
  WakeSignal,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "specs/thread_names.qnt";
const SEED: &str = "0x2399";
const STEPS: usize = 30;

/// How long the threads get to show what a step of a walk leads to.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

type Task = Box<dyn FnOnce() + Send>;
type Factory = Arc<dyn ThreadFactory>;
/// Says whether two requests agree in one field.
type Same = fn(&Shown, &Shown) -> bool;

/// One request for a thread, as the tables of `Contract` in the model have it.
#[derive(Clone, Debug)]
struct Shown {
  by: String,
  factory: String,
  platform: String,
  answer: String,
  runs: usize,
  /// The name of the thread on which the task began last.
  thread: String,
}

/// What one can see of a system, as `Contract` in the model has it.
#[derive(Clone, Debug)]
struct Seen {
  is_up: bool,
  requests: Vec<Shown>,
}

impl Seen {
  /// Names the fields in which two of them differ.
  fn differences(model: &Self, system: &Self) -> Vec<&'static str> {
    if model.is_up != system.is_up {
      return vec!["isUp"];
    }
    let (model, system) = (&model.requests, &system.requests);
    if model.len() != system.len() {
      return vec!["asked"];
    }
    let fields: [(&'static str, Same); 6] = [
      ("by", |one, other| one.by == other.by),
      ("factory", |one, other| one.factory == other.factory),
      ("platform", |one, other| one.platform == other.platform),
      ("answer", |one, other| one.answer == other.answer),
      ("runs", |one, other| one.runs == other.runs),
      ("thread", |one, other| one.thread == other.thread),
    ];
    let agrees = |same: Same| model.iter().zip(system).all(|(one, other)| same(one, other));
    fields.into_iter().filter_map(|(field, same)| (!agrees(same)).then_some(field)).collect()
  }
}

/// What a running task does next.
enum Order {
  /// It asks its own factory for the thread of this request.
  Ask(usize),
  Return,
}

/// A request, with what the walk has said about it and how far it has come.
struct Request {
  shown: Shown,
  /// The platform has the request.
  has_come: bool,
  starts: Option<bool>,
  answers: bool,
  /// The one who asked goes on.
  has_heard: bool,
  begins: bool,
  orders: VecDeque<Order>,
  has_ended: bool,
}

#[derive(Default)]
struct Facts {
  requests: Vec<Request>,
  /// The walk is over, and no thread waits for its word any more.
  is_over: bool,
}

impl Facts {
  /// Adds a request and returns its number.
  fn add(&mut self, by: &str, factory: &str) -> usize {
    let open = String::from("Open");
    let shown = Shown {
      by: by.to_owned(),
      factory: factory.to_owned(),
      platform: open.clone(),
      answer: open,
      runs: 0,
      thread: String::new(),
    };
    self.requests.push(Request {
      shown,
      has_come: false,
      starts: None,
      answers: false,
      has_heard: false,
      begins: false,
      orders: VecDeque::new(),
      has_ended: false,
    });
    self.requests.len()
  }

  /// The nth request, counted from 1 as in the model.
  fn request(&mut self, n: usize) -> &mut Request {
    &mut self.requests[n - 1]
  }
}

/// Where the walk and the threads of its system tell each other what happens.
#[derive(Default)]
struct Board {
  facts: Mutex<Facts>,
  changed: Condvar,
}

impl Board {
  fn change<T>(&self, change: impl FnOnce(&mut Facts) -> T) -> T {
    let changed = change(&mut self.facts.lock().expect("facts"));
    self.changed.notify_all();
    changed
  }

  /// Holds a thread until the walk has said what `word` looks for.
  fn hold<T>(&self, word: impl Fn(&mut Facts) -> Option<T>) -> T {
    let mut facts = self.facts.lock().expect("facts");
    loop {
      if let Some(said) = word(&mut facts) {
        return said;
      }
      facts = self.changed.wait(facts).expect("facts");
    }
  }

  /// Waits for the threads, and returns whether they were in time.
  fn wait_until(&self, shown: impl Fn(&mut Facts) -> bool) -> bool {
    let facts = self.facts.lock().expect("facts");
    let waited = self.changed.wait_timeout_while(facts, limit(), |facts| !shown(facts)).expect("facts");
    !waited.1.timed_out()
  }

  fn note_begin(&self, n: usize) {
    let name = thread::current().name().unwrap_or_default().to_owned();
    self.change(|facts| {
      let shown = &mut facts.request(n).shown;
      shown.runs += 1;
      shown.thread = name;
    });
  }
}

thread_local! {
  /// The request of the walk that this thread makes.
  static ASKS: Cell<Option<usize>> = const { Cell::new(None) };
}

fn word_for(answer: &result::Result<(), NoThread>) -> String {
  if answer.is_ok() { "Started" } else { "Refused" }.to_owned()
}

/// Asks `factory` for the thread of the request `n`. A factory that fails has told
/// nothing.
fn ask(board: &Arc<Board>, n: usize, factory: &Factory) {
  let task = obedient_task(board, n, factory);
  ASKS.set(Some(n));
  let answer = catch_unwind(AssertUnwindSafe(|| factory.new_thread(task).start()));
  ASKS.set(None);
  board.change(|facts| {
    let request = facts.request(n);
    request.has_heard = true;
    if let Ok(answer) = answer {
      request.shown.answer = word_for(&answer);
    }
  });
}

/// The task of the request `n`, which does what the walk says until it returns.
fn obedient_task(board: &Arc<Board>, n: usize, factory: &Factory) -> Task {
  let (board, factory) = (Arc::clone(board), Arc::clone(factory));
  Box::new(move || {
    board.note_begin(n);
    let next =
      |facts: &mut Facts| if facts.is_over { Some(Order::Return) } else { facts.request(n).orders.pop_front() };
    while let Order::Ask(asked) = board.hold(next) {
      ask(&board, asked, &factory);
    }
  })
}

fn refusal() -> result::Result<(), NoThread> {
  Err(NoThread::new("the walk refuses it".into()))
}

/// Threads of the standard library that start when the walk says so.
struct Platform {
  board: Arc<Board>,
  refuses_the_system: bool,
}

impl Platform {
  /// The system asks by itself.
  fn spawn_at_once(&self, name: &str, task: Task) -> result::Result<(), NoThread> {
    let (factory, _number) = name.rsplit_once('-').expect("the name ends in a number");
    let n = self.board.change(|facts| facts.add("TheScheduler", factory));
    let board = Arc::clone(&self.board);
    let begins = move || {
      board.note_begin(n);
      task();
      board.change(|facts| facts.request(n).has_ended = true);
    };
    let answer = if self.refuses_the_system { refusal() } else { StdThreadSpawner.spawn(name, Box::new(begins)) };
    let word = word_for(&answer);
    self.board.change(|facts| {
      let shown = &mut facts.request(n).shown;
      (shown.platform, shown.answer) = (word.clone(), word);
    });
    self.board.hold(|facts| (answer.is_err() || facts.request(n).shown.runs > 0).then_some(()));
    answer
  }
}

impl ThreadSpawner for Platform {
  fn spawn(&self, name: &str, task: Task) -> result::Result<(), NoThread> {
    let Some(n) = ASKS.take() else { return self.spawn_at_once(name, task) };
    self.board.change(|facts| facts.request(n).has_come = true);
    let starts = self.board.hold(|facts| if facts.is_over { Some(false) } else { facts.request(n).starts });
    let board = Arc::clone(&self.board);
    let held = move || {
      board.hold(|facts| (facts.is_over || facts.request(n).begins).then_some(()));
      task();
      board.change(|facts| facts.request(n).has_ended = true);
    };
    let answer = if starts { StdThreadSpawner.spawn(name, Box::new(held)) } else { refusal() };
    self.board.change(|facts| facts.request(n).shown.platform = word_for(&answer));
    self.board.hold(|facts| (facts.is_over || facts.request(n).answers).then_some(()));
    answer
  }
}

/// The boundary of a system on the platform of the walk.
struct WalkBoundary {
  channel: ChannelBoundary,
  platform: Arc<Platform>,
}

impl ShardBoundary for WalkBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::clone(&self.platform) as Arc<dyn ThreadSpawner>)
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.channel.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// The scheduler of a user. It runs nothing and asks for no thread.
struct SilentScheduler;

struct Unbooked;

impl Cancellable for Unbooked {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    true
  }
}

impl Scheduler for SilentScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(Unbooked))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// The factory of a system, which one who has received it can rename.
fn monitorable(factory: &Factory) -> &MonitorableThreadFactory {
  let factory: &dyn Any = &**factory;
  factory.downcast_ref().expect("the factory of a system is a MonitorableThreadFactory")
}

/// One walk, on a system of its own.
struct Scene {
  board: Arc<Board>,
  /// Whether the user has got the system.
  is_up: bool,
  system: Option<ActorSystem>,
  /// The factories in the hands of the user, by the names that the walk gives them.
  held: BTreeMap<String, Factory>,
  askers: Vec<JoinHandle<()>>,
  /// The threads have not shown in time what a step leads to.
  is_overdue: bool,
}

impl Scene {
  fn start(start: Start) -> Self {
    let board = Arc::new(Board::default());
    let platform = Arc::new(Platform { board: Arc::clone(&board), refuses_the_system: start.is_refused });
    let setup = if start.scheduler == "UsersScheduler" {
      ActorSystemSetup::empty().with_setup(SchedulerSetup::new(|| Arc::new(SilentScheduler) as Arc<dyn Scheduler>))
    } else {
      ActorSystemSetup::empty()
    };
    let boundary = Arc::new(WalkBoundary { channel: ChannelBoundary::new(), platform });
    let started = catch_unwind(AssertUnwindSafe(|| ActorSystem::try_with_setup("sys", boundary, setup)));
    let system = match started {
      | Ok(Ok(system)) => Some(system),
      | Ok(Err(failure)) => {
        let refused = failure.with_cause_ref::<NoThread, _>(|_| ());
        assert_eq!(refused, Ok(Some(())), "the start fails with another error: {failure}");
        None
      },
      // A start that panics has not told its user that the thread is refused.
      | Err(_) => {
        board.change(|facts| facts.request(1).shown.answer = String::from("Open"));
        None
      },
    };
    let held = system.iter().map(|system| (String::from("sys"), system.thread_factory())).collect();
    Self { board, is_up: system.is_some(), system, held, askers: Vec::new(), is_overdue: false }
  }

  fn wait_for(&mut self, n: usize, shown: impl Fn(&Request) -> bool) {
    self.is_overdue |= !self.board.wait_until(|facts| shown(facts.request(n)));
  }

  /// Tells the threads what the walk says about the request `n`.
  fn say(&self, n: usize, word: impl FnOnce(&mut Request)) {
    self.board.change(|facts| word(facts.request(n)));
  }

  fn user_asks(&mut self, factory: &str) {
    let factory = Arc::clone(&self.held[factory]);
    let n = self.board.change(|facts| facts.add("User", monitorable(&factory).name()));
    let board = Arc::clone(&self.board);
    self.askers.push(thread::spawn(move || ask(&board, n, &factory)));
    self.wait_for(n, |request| request.has_come || request.has_heard);
  }

  fn task_asks(&mut self, task: usize) {
    let n = self.board.change(|facts| {
      let factory = facts.request(task).shown.factory.clone();
      facts.add("User", &factory)
    });
    self.say(task, |request| request.orders.push_back(Order::Ask(n)));
    self.wait_for(n, |request| request.has_come || request.has_heard);
  }

  fn decide(&mut self, n: usize, starts: bool) {
    self.say(n, |request| request.starts = Some(starts));
    self.wait_for(n, |request| request.shown.platform != "Open");
  }

  fn answer(&mut self, n: usize) {
    self.say(n, |request| request.answers = true);
    self.wait_for(n, |request| request.has_heard);
  }

  fn end_system(&mut self) {
    if let Some(system) = &mut self.system {
      system.terminate();
      system.run_until_idle();
      self.is_overdue |= !system.is_terminated();
    }
  }

  /// A broken step of the model makes the input of the correct one whose place it
  /// takes.
  fn follow(&mut self, step: &Step) {
    let n = || pick::<usize>(step, "n");
    let factory = || pick::<String>(step, "factory");
    match step.action_taken.as_str() {
      | "userAsks" | "askBugCountsAgain" | "askBugNeedsTheSystem" => self.user_asks(&factory()),
      | "taskAsks" => self.task_asks(n()),
      | "taskReturns" => {
        self.say(n(), |request| request.orders.push_back(Order::Return));
        self.wait_for(n(), |request| request.has_ended);
      },
      | "userRenames" => {
        let name = pick::<String>(step, "name");
        let copy = monitorable(&self.held[&factory()]).with_name(&name);
        self.held.insert(name, Arc::new(copy));
      },
      | "userEndsSystem" => self.end_system(),
      | "userLetsGo" => {
        self.held.clear();
        self.system = None;
      },
      | "platformStarts" => self.decide(n(), true),
      | "platformRefuses" | "refuseBugGivesTheNumberBack" | "refuseBugRunsTheTask" => self.decide(n(), false),
      | "refuseBugIsNotTold" => {
        self.decide(n(), false);
        self.answer(n());
      },
      | "askReturns" | "answerBugSaysStarted" => self.answer(n()),
      | "taskBegins" | "beginBugIgnoresTheNewName" => {
        self.say(n(), |request| request.begins = true);
        self.wait_for(n(), |request| request.shown.runs > 0);
      },
      | other => panic!("the model has another step: {other}"),
    }
  }

  fn observe(&self) -> Seen {
    let requests = self.board.change(|facts| facts.requests.iter().map(|request| request.shown.clone()).collect());
    Seen { is_up: self.is_up, requests }
  }
}

impl Drop for Scene {
  /// Lets everything go that the walk has held back, so that each thread ends.
  fn drop(&mut self) {
    self.board.change(|facts| facts.is_over = true);
    self.end_system();
    self.system = None;
    for asker in self.askers.drain(..) {
      asker.join().unwrap_or(());
    }
    self.board.wait_until(|facts| {
      facts.requests.iter().all(|request| request.has_ended || request.shown.platform != "Started")
    });
  }
}

/// `Contract` in the model.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
  is_up: bool,
  asked: usize,
  by: BTreeMap<usize, String>,
  factory: BTreeMap<usize, String>,
  platform: BTreeMap<usize, String>,
  answer: BTreeMap<usize, String>,
  runs: BTreeMap<usize, usize>,
  ran_on: BTreeMap<usize, ThreadName>,
}

#[derive(Deserialize)]
struct ThreadName {
  factory: String,
  number: usize,
}

impl Contract {
  fn request(&self, n: usize) -> Shown {
    let ThreadName { factory, number } = &self.ran_on[&n];
    let runs = self.runs[&n];
    Shown {
      by: self.by[&n].clone(),
      factory: self.factory[&n].clone(),
      platform: self.platform[&n].clone(),
      answer: self.answer[&n].clone(),
      runs,
      thread: if runs > 0 { format!("{factory}-{number}") } else { String::new() },
    }
  }
}

/// Where the walks and the systems differ. `quint-connect` reads the walks in the
/// order of the file system and stops at the first error, so a difference is noted
/// here and the replay goes on with the next walk.
#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Steps>>);

#[derive(Debug, Default)]
struct Steps {
  /// Each step that was compared, with the scheduler of its walk.
  taken: BTreeSet<String>,
  current: String,
  /// Whether the rest of the walk says nothing more.
  is_over: bool,
  /// Whether the threads were too slow once, so that no further walk is replayed.
  gave_up: bool,
  /// The first difference of each walk: the step, the fields, and an example.
  differences: BTreeMap<Place, String>,
}

/// A step, and the fields in which the system differs after it.
type Place = (String, Vec<&'static str>);

impl Trail {
  fn compare(&self, model: &Seen, system: &Seen) {
    let mut steps = self.0.borrow_mut();
    let fields = Seen::differences(model, system);
    if !fields.is_empty() {
      let place = (steps.current.clone(), fields);
      steps.differences.entry(place).or_insert_with(|| format!("model {model:?}, system {system:?}"));
      steps.is_over = true;
    }
  }

  /// Fails when the threads were too slow once: no walk was replayed after that.
  fn assert_replayed_to_the_end(&self) {
    let steps = self.0.borrow();
    assert!(!steps.gave_up, "the threads were too slow at {}, and no walk was replayed after it", steps.current);
  }
}

/// A state of the model, or what the replay sees with the trail to note it in.
#[derive(Debug)]
struct Compared {
  seen: Option<Seen>,
  trail: Option<Trail>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let contract = Contract::deserialize(deserializer)?;
    let requests = (1..=contract.asked).map(|n| contract.request(n)).collect();
    Ok(Self { seen: Some(Seen { is_up: contract.is_up, requests }), trail: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, system) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(seen), Some(trail)) = (&model.seen, &system.seen, &system.trail) {
      trail.compare(model, seen);
    }
    true
  }
}

struct Replay {
  scene: Option<Scene>,
  start: Start,
  trail: Trail,
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken));
  T::deserialize(value.clone()).expect("a value of the model")
}

/// How a walk starts its system.
#[derive(Clone, Copy, Default)]
struct Start {
  scheduler: &'static str,
  /// The platform has no thread for the scheduler.
  is_refused: bool,
}

impl Start {
  fn of(step: &Step) -> Self {
    let action = step.action_taken.as_str();
    let is_refused = ["initRefused", "initBugGoesOnWithoutItsScheduler"].contains(&action);
    let scheduler = match action {
      | "initBugThreadBesideTheUsersScheduler" => "UsersScheduler",
      | "initBugSchedulerHasTheSystemsName" => "DefaultScheduler",
      | _ if !is_refused && pick::<String>(step, "scheduler") == "UsersScheduler" => "UsersScheduler",
      | _ => "DefaultScheduler",
    };
    Self { scheduler, is_refused }
  }
}

impl Replay {
  /// Notes the step and returns whether the walk is still to be followed.
  fn follows(&self, action: &str, starts: bool) -> bool {
    let mut steps = self.trail.0.borrow_mut();
    steps.is_over = steps.gave_up || (steps.is_over && !starts);
    if steps.is_over {
      return false;
    }
    steps.taken.insert(format!("{}: {action}", self.start.scheduler));
    steps.current = action.to_owned();
    true
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    DriverConfig { state: &["s"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let starts = step.action_taken.starts_with("init");
    if starts {
      self.start = Start::of(step);
    }
    if !self.follows(&step.action_taken, starts) {
      return Ok(());
    }
    if starts {
      // The system of the walk before ends first.
      self.scene = None;
      self.scene = Some(Scene::start(self.start));
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with its start");
    scene.follow(step);
    self.trail.0.borrow_mut().gave_up = scene.is_overdue;
    Ok(())
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let is_over = replay.trail.0.borrow().is_over;
    let seen = replay.scene.as_ref().filter(|_| !is_over).map(Scene::observe);
    Ok(Self { seen, trail: Some(replay.trail.clone()) })
  }
}

fn follow_walks(init: &str, step: &str, count: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { scene: None, start: Start::default(), trail: trail.clone() };
  let config = Config {
    test_name: format!("thread_names from {init} by {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("thread_names".to_owned()),
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(count),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  run_test(replay, config).unwrap_or_else(|error| panic!("{step} was not replayed to its end: {error:#}"));
  trail
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_threads_of_a_system_keep_the_contract() {
  let trail = follow_walks("init", "stepWithoutPools", 800);
  trail.assert_replayed_to_the_end();
  let steps = trail.0.borrow();
  assert!(steps.differences.is_empty(), "the system leaves the model: {:#?}", steps.differences);
  let actions = [
    "initUp",
    "userAsks",
    "taskAsks",
    "taskReturns",
    "userRenames",
    "userEndsSystem",
    "userLetsGo",
    "platformStarts",
    "platformRefuses",
    "askReturns",
    "taskBegins",
  ];
  let every_step = ["DefaultScheduler", "UsersScheduler"]
    .into_iter()
    .flat_map(|scheduler| actions.iter().map(move |action| format!("{scheduler}: {action}")))
    .chain([String::from("DefaultScheduler: initRefused")])
    .collect();
  assert_eq!(steps.taken, every_step);
}

/// A broken version of the contract, and where the system first differs from it.
type Broken = (&'static str, &'static str, &'static [(&'static str, &'static [&'static str])]);

const BROKEN: [Broken; 11] = [
  ("initBugCountsFromZero", "stepWithoutPools", &[("initBugCountsFromZero", &["thread"]), ("taskBegins", &["thread"])]),
  (
    "initBugSchedulerHasTheSystemsName",
    "stepWithoutPools",
    &[("initBugSchedulerHasTheSystemsName", &["factory", "thread"])],
  ),
  ("initBugThreadBesideTheUsersScheduler", "stepWithoutPools", &[("initBugThreadBesideTheUsersScheduler", &["asked"])]),
  ("initBugGoesOnWithoutItsScheduler", "stepWithoutPools", &[("initBugGoesOnWithoutItsScheduler", &["isUp"])]),
  ("init", "any { stepWithoutPools, askBugCountsAgain }", &[("taskBegins", &["thread"])]),
  ("init", "any { stepWithoutPools, askBugNeedsTheSystem }", &[("askBugNeedsTheSystem", &["answer"])]),
  ("init", "any { stepWithoutPools, refuseBugGivesTheNumberBack }", &[("taskBegins", &["thread"])]),
  ("init", "any { stepWithoutPools, refuseBugIsNotTold }", &[("refuseBugIsNotTold", &["answer"])]),
  ("init", "any { stepWithoutPools, refuseBugRunsTheTask }", &[("refuseBugRunsTheTask", &["runs", "thread"])]),
  ("init", "any { stepWithoutPools, answerBugSaysStarted }", &[("answerBugSaysStarted", &["answer"])]),
  ("init", "any { stepWithoutPools, beginBugIgnoresTheNewName }", &[("beginBugIgnoresTheNewName", &["thread"])]),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_threads_of_a_system_differ_from_each_broken_contract() {
  for (init, step, caught) in BROKEN {
    let trail = follow_walks(init, step, 200);
    trail.assert_replayed_to_the_end();
    let found: BTreeSet<Place> = trail.0.borrow().differences.keys().cloned().collect();
    let expected = caught.iter().map(|(action, fields)| ((*action).to_owned(), fields.to_vec())).collect();
    assert_eq!(found, expected, "`{step}` from `{init}`");
  }
}
