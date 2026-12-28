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

//! Replays the walks of `../kernel/specs/interface/thread_names_contract.qnt` on real actor systems (#2399).
//!
//! The platform of each system stands between the factory of the system and the
//! threads of the standard library. It holds a request until the walk decides it,
//! and a thread until the walk lets its task begin. A thread that no user of the
//! walk has asked for is the scheduler's, or, once the walk ends the system, the
//! one that ends the process. Nothing holds them back, but a walk may begin with
//! the refusal of the first, and then the start of the system fails.
//!
//! A pool starts its threads without this platform, so the thread of a pool begins
//! at once. The pool of the walks is the executor of a dispatcher of the system.
//! `system_thread_numbers_test.rs` checks the numbers of the other kinds of pools.

mod support {
  mod spawner_boundary;
  mod walk;

  pub(super) use spawner_boundary::SpawnerBoundary;
  pub(super) use walk::{pick, Board, Compared, Place, Seen, Trail};
}

use std::{
  any::Any,
  cell::Cell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  result,
  sync::{Arc, Mutex},
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory, StdThreadSpawner,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{
      coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
      ActorSystem,
    },
    logging::{
      filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
      Error as LogError, LogEvent,
    },
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
  },
  dispatch::{
    thread_pool_builder::MonitorableThreadFactory, DispatcherConfig, DispatcherKind, DispatcherPrerequisites,
    Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  event::EventClass,
};
use fraktor_actor_port::{
  thread::{NoThread, ThreadFactory, ThreadSpawner},
  ProcessExit,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;
use support::{pick, Board, Compared, Place, Seen, SpawnerBoundary, Trail};

const SPEC: &str = "../kernel/specs/interface/thread_names_contract.qnt";
const SEED: &str = "0x2399";
const STEPS: usize = 30;
/// The dispatcher whose pool has the name `PoolName` of the model.
const POOL: &str = "pool";
/// `MaxRequests` in the model. A pool with so many threads starts one for each task.
const POOL_THREADS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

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
  /// How many error lines the system's log has written for this thread.
  lines: usize,
}

/// What one can see of a system, as `Contract` in the model has it.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Contract")]
struct Sight {
  is_up: bool,
  exit_thread: String,
  requests: Vec<Shown>,
}

impl Seen for Sight {
  fn differences(model: &Self, system: &Self) -> Vec<&'static str> {
    if model.is_up != system.is_up {
      return vec!["isUp"];
    }
    if model.exit_thread != system.exit_thread {
      return vec!["exitThread"];
    }
    let (model, system) = (&model.requests, &system.requests);
    if model.len() != system.len() {
      return vec!["asked"];
    }
    let fields: [(&'static str, Same); 7] = [
      ("by", |one, other| one.by == other.by),
      ("factory", |one, other| one.factory == other.factory),
      ("platform", |one, other| one.platform == other.platform),
      ("answer", |one, other| one.answer == other.answer),
      ("runs", |one, other| one.runs == other.runs),
      ("thread", |one, other| one.thread == other.thread),
      ("lines", |one, other| one.lines == other.lines),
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
  Fail,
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
  /// The walk ends the system.
  is_ending: bool,
  /// The names of the threads that the system has started since then.
  exit_threads: Vec<String>,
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
      lines: 0,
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

type SceneBoard = Arc<Board<Facts>>;

/// Notes that the task of the request `n` begins on this thread.
fn note_begin(board: &SceneBoard, n: usize) {
  let name = thread::current().name().unwrap_or_default().to_owned();
  board.change(|facts| {
    let shown = &mut facts.request(n).shown;
    shown.runs += 1;
    shown.thread = name;
  });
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
fn ask(board: &SceneBoard, n: usize, factory: &Factory) {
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
fn obedient_task(board: &SceneBoard, n: usize, factory: &Factory) -> Task {
  let (board, factory) = (Arc::clone(board), Arc::clone(factory));
  Box::new(move || {
    note_begin(&board, n);
    let next =
      |facts: &mut Facts| if facts.is_over { Some(Order::Return) } else { facts.request(n).orders.pop_front() };
    loop {
      match board.hold(next) {
        | Order::Ask(asked) => ask(&board, asked, &factory),
        | Order::Return => break,
        | Order::Fail => panic!("the walk fails the task"),
      }
    }
  })
}

fn refusal() -> result::Result<(), NoThread> {
  Err(NoThread::new("the walk refuses it".into()))
}

/// Threads of the standard library that start when the walk says so.
struct Platform {
  board: SceneBoard,
  refuses_the_system: bool,
}

impl Platform {
  /// The system asks by itself.
  fn spawn_at_once(&self, name: &str, task: Task) -> result::Result<(), NoThread> {
    let is_ending = self.board.change(|facts| {
      facts.exit_threads.extend(facts.is_ending.then(|| name.to_owned()));
      facts.is_ending
    });
    if is_ending {
      return StdThreadSpawner.spawn(name, task);
    }
    let (factory, _number) = name.rsplit_once('-').expect("the name ends in a number");
    let n = self.board.change(|facts| facts.add("TheScheduler", factory));
    let board = Arc::clone(&self.board);
    let begins = move || {
      note_begin(&board, n);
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

/// The end of the process, which the walks do without.
struct NoExit;

impl ProcessExit for NoExit {
  fn exit(&self, _exit_code: i32) {}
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
  board: SceneBoard,
  /// Whether the user has got the system.
  is_up: bool,
  system: Option<ActorSystem>,
  /// Owns the log subscriber so it keeps working after `system` ends and is dropped.
  observer: ActorSystem,
  /// The copy of the system's thread factory handed to the user's scheduler.
  scheduler_factory: Option<Factory>,
  /// The factories in the hands of the user, by the names that the walk gives them.
  held: BTreeMap<String, Factory>,
  askers: Vec<JoinHandle<()>>,
  /// The threads have not shown in time what a step leads to.
  is_overdue: bool,
}

impl Scene {
  fn start(start: Start) -> Self {
    let board = SceneBoard::default();
    let mut observer = ActorSystem::with_setup(
      "observer",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty()
        .with_setup(SchedulerSetup::new(|_, _, _| Arc::new(SilentScheduler) as Arc<dyn Scheduler>)),
    );
    let log_board = Arc::clone(&board);
    let listener = observer.function_ref("error-log", move |_sender, message| {
      let Some(error) = message.downcast_ref::<LogError>() else { return };
      if error.log_source() != "org.apache.pekko.actor.ActorSystemImpl(sys)" {
        return;
      }
      if let Some(thread_name) = error
        .message()
        .and_then(|text| text.strip_prefix("Uncaught error from thread ["))
        .and_then(|rest| rest.strip_suffix(']'))
      {
        log_board.change(|facts| {
          if let Some(request) = facts.requests.iter_mut().find(|request| request.shown.thread == thread_name) {
            request.shown.lines += 1;
          }
        });
      }
    });
    let platform = Arc::new(Platform { board: Arc::clone(&board), refuses_the_system: start.is_refused });
    let config = CoordinatedShutdownConfig { exit_process: true, ..CoordinatedShutdownConfig::default() };
    let shutdown = CoordinatedShutdownSettings::try_from(config).expect("the settings of the shutdown");
    // The actors of the system run on the walk's own thread, so that no other pool
    // takes a number.
    let on_the_caller = [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID]
      .map(|id| DispatcherConfig { id: id.to_owned(), kind: DispatcherKind::CallingThread });
    let pool = Arc::new(ThreadPoolExecutorFactory::new(POOL_THREADS));
    let dispatchers = Dispatchers::new(on_the_caller.to_vec()).with_executor(POOL, pool, Throughput::new(5));
    let mut setup = ActorSystemSetup::empty()
      .with_setup(shutdown)
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers)
      .with_setup(LoggingFilterSetup::new(move |stream| {
        stream.subscribe(Some(listener.clone()), EventClass::of::<LogError>());
        Arc::new(DefaultLoggingFilter::new(stream)) as Arc<dyn LoggingFilter>
      }));
    let has_users_scheduler = start.scheduler == "UsersScheduler";
    let captured_factory = Arc::new(Mutex::new(None::<Factory>));
    if has_users_scheduler {
      let slot = Arc::clone(&captured_factory);
      setup = setup.with_setup(SchedulerSetup::new(move |_settings, _log, threads| {
        *slot.lock().unwrap() = Some(threads);
        Arc::new(SilentScheduler) as Arc<dyn Scheduler>
      }));
    }
    let boundary = Arc::new(SpawnerBoundary::new(ChannelBoundary::new(), platform, Some(Arc::new(NoExit))));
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
    // An actor gets the factory from the system of its context.
    let factory_of = |system: &ActorSystem| {
      if has_users_scheduler {
        system.downgrade().thread_factory()
      } else {
        system.thread_factory()
      }
    };
    let held = system.iter().map(|system| (String::from("sys"), factory_of(system))).collect();
    let scheduler_factory = captured_factory.lock().unwrap().take();
    Self {
      board,
      is_up: system.is_some(),
      system,
      observer,
      scheduler_factory,
      held,
      askers: Vec::new(),
      is_overdue: false,
    }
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

  /// The pool of a dispatcher gets a task, for which it starts a thread.
  fn pool_asks(&mut self) {
    let system = self.system.as_ref().expect("a system that has not ended");
    let pool = system.dispatcher_execution_context(POOL).expect("the dispatcher runs tasks");
    let n = self.board.change(|facts| {
      let n = facts.add("Pool", &format!("sys-{POOL}"));
      let started = String::from("Started");
      let shown = &mut facts.request(n).shown;
      (shown.platform, shown.answer) = (started.clone(), started);
      n
    });
    let board = Arc::clone(&self.board);
    pool
      .execute(Box::new(move || {
        note_begin(&board, n);
        board.change(|facts| facts.request(n).has_ended = true);
      }))
      .expect("the executor takes the task");
    self.wait_for(n, |request| request.has_ended);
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
      self.board.change(|facts| facts.is_ending = true);
      system.terminate();
      system.run_until_idle();
      self.is_overdue |= !system.is_terminated();
    }
  }

  /// A broken step of the model makes the input of the correct one whose place it
  /// takes.
  fn follow(&mut self, step: &dyn StepView) {
    let n = || pick::<usize>(step, "n");
    let factory = || pick::<String>(step, "factory");
    match step.action_taken() {
      | "userAsks" | "askBugCountsAgain" | "askBugNeedsTheSystem" => self.user_asks(&factory()),
      | "taskAsks" => self.task_asks(n()),
      | "poolAsks" | "poolBugCountsForItself" => self.pool_asks(),
      | "taskReturns" | "returnBugIsLogged" => {
        self.say(n(), |request| request.orders.push_back(Order::Return));
        self.wait_for(n(), |request| request.has_ended);
      },
      | "taskFails" | "failBugIsNotLogged" | "failBugIsLoggedTwice" => {
        self.say(n(), |request| request.orders.push_back(Order::Fail));
        self.wait_for(n(), |request| request.has_ended);
      },
      | "userRenames" => {
        let name = pick::<String>(step, "name");
        let copy = monitorable(&self.held[&factory()]).with_name(&name);
        self.held.insert(name, Arc::new(copy));
      },
      | "userTakesTheSchedulersFactory" => {
        let factory = self.scheduler_factory.take().expect("the user's scheduler received a thread factory");
        self.held.insert(String::from("sys-scheduler"), factory);
      },
      | "userEndsSystem" | "endBugAsksTheFactory" => self.end_system(),
      | "userLetsGo" => {
        self.end_system();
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

  fn observe(&self) -> Sight {
    self.board.change(|facts| Sight {
      is_up: self.is_up,
      exit_thread: facts.exit_threads.join(", "),
      requests: facts.requests.iter().map(|request| request.shown.clone()).collect(),
    })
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
    self.observer.terminate();
    self.observer.run_until_idle();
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
  exit_thread: String,
  lines: BTreeMap<usize, usize>,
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
      lines: self.lines[&n],
    }
  }
}

impl From<Contract> for Sight {
  fn from(contract: Contract) -> Self {
    let requests = (1..=contract.asked).map(|n| contract.request(n)).collect();
    Self { is_up: contract.is_up, exit_thread: contract.exit_thread, requests }
  }
}

struct Replay {
  scene: Option<Scene>,
  start: Start,
  trail: Trail,
}

/// How a walk starts its system.
#[derive(Clone, Copy, Default)]
struct Start {
  scheduler: &'static str,
  /// The platform has no thread for the scheduler.
  is_refused: bool,
}

impl Start {
  fn of(step: &dyn StepView) -> Self {
    let action = step.action_taken();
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

impl ReplayDriver for Replay {
  type State = Compared<Sight>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let starts = action.starts_with("init");
    if starts {
      self.start = Start::of(step);
      self.trail.begins();
    }
    if !self.trail.takes(action, format!("{}: {action}", self.start.scheduler)) {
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
    if scene.is_overdue {
      self.trail.gives_up();
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared<Sight>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared<Sight> {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let seen = replay.scene.as_ref().filter(|_| !replay.trail.is_over()).map(Scene::observe);
    Ok(Self::of_system(seen, &replay.trail))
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
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step} was not replayed to its end: {error:#}"));
  trail
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_threads_of_a_system_keep_the_contract() {
  let trail = follow_walks("init", "step", 800);
  trail.assert_replayed_to_the_end();
  let differences = trail.differences();
  assert!(differences.is_empty(), "the system leaves the model: {differences:#?}");
  let actions = [
    "initUp",
    "userAsks",
    "taskAsks",
    "poolAsks",
    "taskReturns",
    "taskFails",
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
    .chain([
      String::from("DefaultScheduler: initRefused"),
      String::from("UsersScheduler: userTakesTheSchedulersFactory"),
    ])
    .collect();
  assert_eq!(trail.taken(), every_step);
}

/// A broken version of the contract, and where the system first differs from it.
type Broken = (&'static str, &'static str, &'static [(&'static str, &'static [&'static str])]);

const BROKEN: [Broken; 16] = [
  ("initBugCountsFromZero", "stepWithoutPools", &[("initBugCountsFromZero", &["thread"]), ("taskBegins", &["thread"])]),
  (
    "initBugSchedulerHasTheSystemsName",
    "stepWithoutPools",
    &[("initBugSchedulerHasTheSystemsName", &["factory", "thread"])],
  ),
  ("initBugThreadBesideTheUsersScheduler", "stepWithoutPools", &[("initBugThreadBesideTheUsersScheduler", &["asked"])]),
  ("initBugGoesOnWithoutItsScheduler", "stepWithoutPools", &[("initBugGoesOnWithoutItsScheduler", &["isUp"])]),
  ("init", "any { stepWithoutPools, askBugCountsAgain }", &[("taskBegins", &["thread"])]),
  ("init", "any { stepWithoutPools, poolBugCountsForItself }", &[("poolBugCountsForItself", &["thread"])]),
  ("init", "any { stepWithoutPools, askBugNeedsTheSystem }", &[("askBugNeedsTheSystem", &["answer"])]),
  ("init", "any { stepWithoutPools, refuseBugGivesTheNumberBack }", &[("taskBegins", &["thread"])]),
  ("init", "any { stepWithoutPools, refuseBugIsNotTold }", &[("refuseBugIsNotTold", &["answer"])]),
  ("init", "any { stepWithoutPools, refuseBugRunsTheTask }", &[("refuseBugRunsTheTask", &["runs", "thread"])]),
  ("init", "any { stepWithoutPools, answerBugSaysStarted }", &[("answerBugSaysStarted", &["answer"])]),
  ("init", "any { stepWithoutPools, endBugAsksTheFactory }", &[("endBugAsksTheFactory", &["exitThread"])]),
  ("init", "any { stepWithoutPools, beginBugIgnoresTheNewName }", &[("beginBugIgnoresTheNewName", &["thread"])]),
  ("init", "any { stepWithoutPools, taskFails, failBugIsNotLogged }", &[("failBugIsNotLogged", &["lines"])]),
  ("init", "any { stepWithoutPools, taskFails, failBugIsLoggedTwice }", &[("failBugIsLoggedTwice", &["lines"])]),
  ("init", "any { stepWithoutPools, taskFails, returnBugIsLogged }", &[("returnBugIsLogged", &["lines"])]),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_threads_of_a_system_differ_from_each_broken_contract() {
  for (init, step, caught) in BROKEN {
    let trail = follow_walks(init, step, 200);
    trail.assert_replayed_to_the_end();
    let found: BTreeSet<Place> = trail.differences().into_keys().collect();
    let expected = caught.iter().map(|(action, fields)| ((*action).to_owned(), fields.to_vec())).collect();
    assert_eq!(found, expected, "`{step}` from `{init}`");
  }
}
