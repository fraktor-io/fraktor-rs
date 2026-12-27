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

//! Replays the walks of `../kernel/specs/interface/scheduler_thread_contract.qnt` on real actor systems (#2399).
//!
//! Each system has one logger and one extension of a library, and both do what the
//! walk says before they let the start go on. The start runs on a thread of its
//! own. When it is over, the walk itself holds the system, as its user would. The
//! tasks run on the thread of the scheduler and stay there until the walk lets
//! them return.
//!
//! The drop of a system whose start fails waits for the end of that system, and so
//! for the scheduler, up to its shutdown timeout. The systems here have a short
//! one.

mod support {
  mod spawner_boundary;
  mod walk;

  pub(super) use spawner_boundary::SpawnerBoundary;
  pub(super) use walk::{pick, Board, Compared, Place, Seen, Trail};
}

use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::{thread_pool::ForkJoinExecutorFactory, StdThreadSpawner};
use fraktor_actor_kernel::{
  kernel::{
    actor::{
      actor_system::{
        configuration::{LoggingSettings, SchedulerSettings},
        ActorSystem, WeakActorSystem,
      },
      extension::{Extension, ExtensionError, ExtensionId},
      logging::{InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup},
      scheduler::{FnSchedulerTask, InlineTaskExecutor},
      setup::ActorSystemSetup,
      supervision::ActorError,
      Actor, ActorContext, Props,
    },
    dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
    message::Message,
  },
  library_extension,
};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;
use support::{pick, Board, Compared, Place, Seen, SpawnerBoundary, Trail};

const SPEC: &str = "../kernel/specs/interface/scheduler_thread_contract.qnt";
const SEED: &str = "0x2725";
const STEPS: usize = 9;

/// The stages of a start, as the model names them.
const AT_THE_LOGGER: &str = "AtTheLogger";
const AT_THE_EXTENSION: &str = "AtTheExtension";
const OVER: &str = "Over";

/// What one sees of a system at rest: some fields of `Contract` in the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  stage: String,
  extensions: usize,
  begun: BTreeSet<usize>,
  has_thread: bool,
}

impl Seen for Shown {
  fn differences(model: &Self, system: &Self) -> Vec<&'static str> {
    let is_same_stage = model.stage == system.stage;
    let fields = [
      ("stage", is_same_stage),
      ("extensions", model.extensions == system.extensions),
      ("begun", model.begun == system.begun),
      // Nobody looks for the thread before the start is over.
      ("thread", !is_same_stage || model.has_thread == system.has_thread),
    ];
    fields.into_iter().filter_map(|(field, agrees)| (!agrees).then_some(field)).collect()
  }
}

/// What one does with a system.
#[derive(Clone, Copy, Debug)]
enum Act {
  /// Books a task that is due at once, or in an hour.
  Book { is_due: bool },
  /// Asks the factory of the system for a thread.
  AskForThread,
  /// Tells the system to end.
  Tell,
}

/// How one goes on who has held something back.
#[derive(Clone, Copy, Debug)]
enum Outcome {
  Success,
  Error,
  Panic,
}

#[derive(Clone, Copy, Debug)]
enum Order {
  Do(Act),
  GoOn(Outcome),
}

/// One who waits for the word of the walk.
#[derive(Default)]
struct Listener {
  orders: VecDeque<Order>,
  is_waiting: bool,
}

impl Listener {
  fn has_done_all(&self) -> bool {
    self.is_waiting && self.orders.is_empty()
  }
}

#[derive(Default)]
struct Booked {
  is_due: bool,
  /// The name of the thread on which it has begun.
  thread: Option<String>,
  has_returned: bool,
}

struct Thread {
  name: String,
  has_ended: bool,
}

#[derive(Default)]
struct Facts {
  stage: &'static str,
  /// The logger, and after it the one who makes the extension.
  holder: Listener,
  /// The name of the thread on which the logger runs.
  loggers_thread: Option<String>,
  /// The task on the thread of the scheduler.
  task: Listener,
  extensions: usize,
  tasks: Vec<Booked>,
  /// The threads that the platform has started for the system.
  threads: Vec<Thread>,
  /// Somebody has told the system to end, or its start has failed.
  is_ending: bool,
  /// What the start has returned.
  system: Option<ActorSystem>,
  /// The walk is over, and everybody goes on without it.
  is_over: bool,
}

impl Facts {
  fn is_busy(&self) -> bool {
    self.tasks.iter().any(|task| task.thread.is_some() && !task.has_returned)
  }

  fn has_the_schedulers_thread(&self) -> bool {
    self.threads.iter().any(|thread| thread.name.contains("-scheduler-") && !thread.has_ended)
  }

  /// Whether everybody waits for the walk, and the system has done what it does by
  /// itself: a free thread takes the task that waits, or goes.
  fn is_at_rest(&self) -> bool {
    if self.stage != OVER && !self.holder.has_done_all() {
      return false;
    }
    if self.is_busy() {
      return self.task.has_done_all();
    }
    if self.is_ending {
      return self.stage != OVER || !self.has_the_schedulers_thread();
    }
    self.tasks.iter().all(|task| !task.is_due || task.thread.is_some())
  }

  fn show(&self) -> Shown {
    let begun = self.tasks.iter().zip(1..).filter_map(|(task, n)| task.thread.is_some().then_some(n)).collect();
    Shown {
      stage: self.stage.to_owned(),
      extensions: self.extensions,
      begun,
      has_thread: self.stage != OVER || self.has_the_schedulers_thread(),
    }
  }
}

type SceneBoard = Arc<Board<Facts>>;
/// Finds the one who waits in the facts.
type Who = fn(&mut Facts) -> &mut Listener;

/// Does with the system what the walk says, until the walk lets the caller go on.
fn obey(board: &SceneBoard, who: Who, system: &WeakActorSystem, end: impl Fn()) -> Outcome {
  loop {
    board.change(|facts| who(facts).is_waiting = true);
    let order = board.hold(|facts| {
      let next = if facts.is_over { Some(Order::GoOn(Outcome::Success)) } else { who(facts).orders.pop_front() };
      who(facts).is_waiting = next.is_none();
      next
    });
    match order {
      | Order::Do(act) => carry_out(board, act, system, &end),
      | Order::GoOn(outcome) => return outcome,
    }
  }
}

fn carry_out(board: &SceneBoard, act: Act, system: &WeakActorSystem, end: impl Fn()) {
  match act {
    | Act::Book { is_due } => book(board, is_due, system),
    | Act::AskForThread => {
      system.thread_factory().new_thread(Box::new(|| {})).start().expect("the platform has threads");
    },
    | Act::Tell => {
      end();
      board.change(|facts| facts.is_ending = true);
    },
  }
}

/// Books a task that does on the thread of the scheduler what the walk says.
fn book(board: &SceneBoard, is_due: bool, system: &WeakActorSystem) {
  let n = board.change(|facts| {
    facts.tasks.push(Booked { is_due, ..Booked::default() });
    facts.tasks.len() - 1
  });
  let (noted, held) = (Arc::clone(board), system.clone());
  let task = FnSchedulerTask::new(move || {
    let thread = thread::current().name().unwrap_or_default().to_owned();
    noted.change(|facts| facts.tasks[n].thread = Some(thread));
    obey(&noted, |facts| &mut facts.task, &held, || drop(held.terminate()));
    noted.change(|facts| facts.tasks[n].has_returned = true);
  });
  let delay = if is_due { Duration::from_millis(1) } else { Duration::from_secs(3600) };
  let booked = system.scheduler().schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new()));
  drop(booked.expect("a system that goes on takes the task"));
}

/// The only logger of a system.
struct HeldLogger(SceneBoard);

impl Actor for HeldLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      let thread = thread::current().name().map(str::to_owned);
      self.0.change(|facts| {
        facts.stage = AT_THE_LOGGER;
        facts.loggers_thread = thread;
      });
      let system = context.system();
      match obey(&self.0, |facts| &mut facts.holder, &system, || drop(system.terminate())) {
        | Outcome::Success => context.tell(&context.sender(), LoggerInitialized),
        | Outcome::Error => context.tell(&context.sender(), String::from("another answer")),
        | Outcome::Panic => panic!("the walk lets the logger panic"),
      }
    }
    Ok(())
  }
}

/// The boards of the systems, by the names of these.
static BOARDS: Mutex<BTreeMap<String, SceneBoard>> = Mutex::new(BTreeMap::new());

struct HeldExtension;

impl Extension for HeldExtension {}

/// The extension that the start of each system in this binary makes.
struct HeldExtensionId;

impl ExtensionId for HeldExtensionId {
  type Ext = HeldExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> result::Result<HeldExtension, ExtensionError> {
    let board = BOARDS.lock().expect("boards")[system.name()].clone();
    board.change(|facts| {
      facts.stage = AT_THE_EXTENSION;
      facts.extensions += 1;
    });
    match obey(&board, |facts| &mut facts.holder, &system.downgrade(), || drop(system.terminate())) {
      | Outcome::Success => Ok(HeldExtension),
      | Outcome::Error => Err(ExtensionError::new("OnPurpose", "the walk lets the extension fail")),
      | Outcome::Panic => panic!("the walk lets the extension panic"),
    }
  }
}

library_extension!(HeldExtensionId);

/// Threads of the standard library, whose names and ends are noted.
struct NotedThreads(SceneBoard);

impl ThreadSpawner for NotedThreads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> result::Result<(), NoThread> {
    let board = Arc::clone(&self.0);
    let n = board.change(|facts| {
      facts.threads.push(Thread { name: name.to_owned(), has_ended: false });
      facts.threads.len() - 1
    });
    let noted = move || {
      task();
      board.change(|facts| facts.threads[n].has_ended = true);
    };
    StdThreadSpawner.spawn(name, Box::new(noted))
  }
}

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// Starts a system and leaves it on the board. A start that fails leaves none.
///
/// The default dispatcher runs on a real pool so that `terminate()` drives
/// actor shutdown and scheduler teardown on its own, as Pekko's
/// `default-dispatcher` does, whether called during startup or after it.
fn start_system(name: &str, board: &SceneBoard) {
  let held = Arc::clone(board);
  let logger = LoggerSpec::new("Held", Props::new(move || HeldLogger(Arc::clone(&held))));
  let timeout = dilated(Duration::from_secs(60));
  let pool_threads = NonZeroUsize::new(2).expect("non-zero pool size");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::new(pool_threads)),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![logger]))
    .with_setup(LoggingSettings::defaults().with_logger_startup_timeout(timeout))
    .with_setup(SchedulerSettings::defaults().with_shutdown_timeout(dilated(Duration::from_millis(100))));
  let threads = Arc::new(NotedThreads(Arc::clone(board)));
  let boundary = Arc::new(SpawnerBoundary::new(ChannelBoundary::new(), threads, None));
  let started = catch_unwind(AssertUnwindSafe(|| ActorSystem::try_with_setup(name, boundary, setup)));
  let system = started.ok().and_then(result::Result::ok);
  board.change(|facts| {
    facts.stage = OVER;
    facts.is_ending |= system.is_none();
    facts.system = system;
  });
}

/// One walk, on a system of its own.
struct Scene {
  name: String,
  board: SceneBoard,
  /// The system, once the walk holds it.
  system: Option<ActorSystem>,
}

impl Scene {
  /// Starts a system on a thread of its own.
  fn start() -> Self {
    static STARTED: AtomicUsize = AtomicUsize::new(0);
    let name = format!("Held{}", STARTED.fetch_add(1, Ordering::Relaxed));
    let board = SceneBoard::default();
    BOARDS.lock().expect("boards").insert(name.clone(), Arc::clone(&board));
    let (started, held) = (name.clone(), Arc::clone(&board));
    thread::spawn(move || start_system(&started, &held));
    Self { name, board, system: None }
  }

  /// Waits for the system, and returns whether it was in time.
  fn comes_to_rest(&self) -> bool {
    self.board.wait_until(|facts| facts.is_at_rest())
  }

  fn stage(&self) -> &'static str {
    self.board.change(|facts| facts.stage)
  }

  fn show(&self) -> Shown {
    self.board.change(|facts| facts.show())
  }

  fn holder_does(&mut self, act: Act) {
    if self.stage() != OVER {
      return self.board.change(|facts| facts.holder.orders.push_back(Order::Do(act)));
    }
    if self.system.is_none() {
      self.system = self.board.change(|facts| facts.system.take());
    }
    let system = self.system.as_ref().expect("a system that goes on");
    carry_out(&self.board, act, &system.downgrade(), || drop(system.terminate()));
  }

  fn holder_goes_on(&self, outcome: Outcome) {
    self.board.change(|facts| facts.holder.orders.push_back(Order::GoOn(outcome)));
  }

  fn task_gets(&self, order: Order) {
    self.board.change(|facts| facts.task.orders.push_back(order));
  }

  /// A broken step of the model makes the input of the correct one whose place it
  /// takes.
  fn follow(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "taskIsBooked" => self.holder_does(Act::Book { is_due: pick(step, "isDue") }),
      | "bookBugWaitsForTheStart" => self.holder_does(Act::Book { is_due: true }),
      | "taskReturns" | "returnBugLeavesTheThread" => self.task_gets(Order::GoOn(Outcome::Success)),
      | "loggerAnswers" | "answerBugMakesTheExtension" | "extensionIsMade" => self.holder_goes_on(Outcome::Success),
      | "extensionFails" | "failBugLeavesTheThread" | "failBugWaitsForTheTask" | "failBugRunsWhatWaits" => {
        let is_panic = pick::<String>(step, "how") == "Panic";
        self.holder_goes_on(if is_panic { Outcome::Panic } else { Outcome::Error });
      },
      | "systemIsTold" if pick::<String>(step, "teller") == "Task" => self.task_gets(Order::Do(Act::Tell)),
      | "systemIsTold" => self.holder_does(Act::Tell),
      | other => panic!("the model has another step: {other}"),
    }
  }

  /// Lets everybody go on without the walk, and waits until the system has ended.
  fn let_go(&mut self) {
    self.board.change(|facts| facts.is_over = true);
    if self.board.wait_until(|facts| facts.stage == OVER) {
      let left = self.board.change(|facts| facts.system.take());
      // The drop of a system waits for its end.
      drop(self.system.take().or(left));
    }
    self.board.wait_until(|facts| !facts.has_the_schedulers_thread());
    BOARDS.lock().expect("boards").remove(&self.name);
  }

  /// Ends the system. The tasks that are due in an hour have not run by then.
  fn end(mut self) {
    self.let_go();
    let is_early = self.board.change(|facts| facts.tasks.iter().any(|task| !task.is_due && task.thread.is_some()));
    assert!(!is_early, "a task has run that was not due when the system ended");
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.let_go();
  }
}

#[test]
fn a_task_of_a_logger_runs_while_the_system_starts() {
  let mut scene = Scene::start();
  scene.holder_does(Act::Book { is_due: true });
  assert!(scene.comes_to_rest(), "the task does not run while the logger holds the start back");
  let began = scene.board.change(|facts| (facts.stage, facts.tasks[0].thread.clone()));
  assert_eq!(began, (AT_THE_LOGGER, Some(format!("{}-scheduler-1", scene.name))));
}

/// The number in the name `<owner>-<number>` of a thread.
fn number_of(thread: &str, owner: &str) -> usize {
  let number = thread.strip_prefix(owner).and_then(|rest| rest.strip_prefix('-'));
  number.and_then(|number| number.parse().ok()).unwrap_or_else(|| panic!("{thread} is no thread of {owner}"))
}

/// The scheduler is made before the dispatchers (`actor/ActorSystem.scala:996` and
/// `:1017`), and the guardians start before the loggers
/// (`actor/ActorRefProvider.scala:620-627`). All executors take their numbers from
/// the counter of the system (`dispatch/ThreadPoolBuilder.scala:235-253`), so the
/// thread that the logger asks for comes after the one that the logger runs on. How
/// many threads the pools have started by then is up to the pools.
#[test]
fn the_scheduler_has_the_first_thread_though_a_logger_asks_for_one() {
  let mut scene = Scene::start();
  scene.holder_does(Act::AskForThread);
  assert!(scene.comes_to_rest(), "the logger does not get a thread");
  let (names, own): (Vec<_>, _) = scene
    .board
    .change(|facts| (facts.threads.iter().map(|thread| thread.name.clone()).collect(), facts.loggers_thread.clone()));
  let [first, asked] = names.as_slice() else { panic!("the system has other threads: {names:?}") };
  assert_eq!(*first, format!("{}-scheduler-1", scene.name));
  let own = own.expect("the thread of the logger has a name");
  let own_number = number_of(&own, &format!("{}-{DEFAULT_DISPATCHER_ID}", scene.name));
  assert!(own_number > 1, "{own} has the number of the scheduler");
  assert!(number_of(asked, &scene.name) > own_number, "{asked} does not come after {own}");
}

#[test]
fn a_system_told_to_end_while_it_starts_makes_no_library_extension() {
  let mut scene = Scene::start();
  scene.holder_does(Act::Tell);
  scene.holder_goes_on(Outcome::Success);
  assert!(scene.comes_to_rest(), "the system does not end");
  let ended = Shown { stage: OVER.to_owned(), extensions: 0, begun: BTreeSet::new(), has_thread: false };
  assert_eq!(scene.show(), ended);
}

/// The model leaves the failure of a logger out.
#[test]
fn a_failed_start_leaves_no_thread() {
  let failures: [(&[Outcome], usize); 3] =
    [(&[Outcome::Error], 0), (&[Outcome::Success, Outcome::Error], 1), (&[Outcome::Success, Outcome::Panic], 1)];
  for (outcomes, extensions) in failures {
    let mut scene = Scene::start();
    scene.holder_does(Act::Book { is_due: false });
    outcomes.iter().for_each(|outcome| scene.holder_goes_on(*outcome));
    assert!(scene.comes_to_rest(), "the system does not end after {outcomes:?}");
    let ended = Shown { stage: OVER.to_owned(), extensions, begun: BTreeSet::new(), has_thread: false };
    assert_eq!(scene.show(), ended, "{outcomes:?}");
    assert!(scene.board.change(|facts| facts.system.is_none()), "the start succeeds after {outcomes:?}");
    scene.end();
  }
}

struct Replay {
  scene: Option<Scene>,
  trail: Trail,
}

/// The stage in which a step is taken, the step, and what it has picked.
fn kind_of(stage: &str, step: &dyn StepView) -> String {
  let action = step.action_taken();
  let picked = match action {
    | "taskIsBooked" => pick::<bool>(step, "isDue").to_string(),
    | "extensionFails" => pick(step, "how"),
    | "systemIsTold" => pick(step, "teller"),
    | _ => return format!("{stage}: {action}"),
  };
  format!("{stage}: {action} {picked}")
}

impl ReplayDriver for Replay {
  type State = Compared<Shown>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let starts = step.action_taken() == "init";
    if starts {
      // The system of the walk before ends first.
      if let Some(scene) = self.scene.take() {
        scene.end();
      }
      self.trail.begins();
    }
    let kind = kind_of(self.scene.as_ref().map_or("New", Scene::stage), step);
    if !self.trail.takes(step.action_taken(), kind) {
      return Ok(());
    }
    if starts {
      self.scene = Some(Scene::start());
    }
    let scene = self.scene.as_mut().expect("a walk begins with its start");
    if !starts {
      scene.follow(step);
    }
    if !scene.comes_to_rest() {
      self.trail.gives_up();
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared<Shown>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared<Shown> {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let seen = replay.scene.as_ref().filter(|_| !replay.trail.is_over()).map(Scene::show);
    Ok(Self::of_system(seen, &replay.trail))
  }
}

fn follow_walks(step: &str, count: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone() };
  let config = Config {
    test_name: format!("scheduler_thread by {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("scheduler_thread".to_owned()),
      init: Some("init".to_owned()),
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
fn the_thread_of_the_scheduler_keeps_the_contract() {
  let trail = follow_walks("any { step }", 300);
  trail.assert_replayed_to_the_end();
  let differences = trail.differences();
  assert!(differences.is_empty(), "the system leaves the model: {differences:#?}");
  let anywhere = ["taskIsBooked true", "taskIsBooked false", "taskReturns", "systemIsTold Holder", "systemIsTold Task"];
  let somewhere = [
    "New: init",
    "AtTheLogger: loggerAnswers",
    "AtTheExtension: extensionIsMade",
    "AtTheExtension: extensionFails Error",
    "AtTheExtension: extensionFails Panic",
  ];
  let every_step = [AT_THE_LOGGER, AT_THE_EXTENSION, OVER]
    .into_iter()
    .flat_map(|stage| anywhere.iter().map(move |action| format!("{stage}: {action}")))
    .chain(somewhere.into_iter().map(String::from))
    .collect();
  assert_eq!(trail.taken(), every_step);
}

/// The broken steps of the model, and the fields in which the system differs from
/// each.
const BROKEN: [(&str, &[&str]); 6] = [
  ("bookBugWaitsForTheStart", &["begun"]),
  ("answerBugMakesTheExtension", &["stage", "extensions"]),
  ("failBugLeavesTheThread", &["thread"]),
  ("failBugWaitsForTheTask", &["stage"]),
  ("failBugRunsWhatWaits", &["begun"]),
  ("returnBugLeavesTheThread", &["thread"]),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_thread_of_the_scheduler_differs_from_each_broken_contract() {
  for (bug, fields) in BROKEN {
    let trail = follow_walks(&format!("any {{ step, {bug} }}"), 100);
    trail.assert_replayed_to_the_end();
    let found: Vec<Place> = trail.differences().into_keys().collect();
    assert_eq!(found, [(bug.to_owned(), fields.to_vec())]);
  }
}
