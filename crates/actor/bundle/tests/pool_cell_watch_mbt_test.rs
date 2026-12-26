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

//! Replays `../kernel/specs/impl/pool_cell_watch_impl.qnt` on a real pool that `context.actor_of`
//! starts, and on `WeakActorSystem::watch_directly` and `unwatch_directly` (#3052).
//!
//! The start of the pool runs on a thread of its own and stops in the initial resize, which the
//! head calls behind the watches of its routees and before its parent files it
//! (`RoutedActorCell.scala:114-130`). The other steps go on meanwhile. The routees and the
//! subject run on the calling thread. The watcher does not, so it runs only when a step lets it.

use core::result;
use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io,
  rc::Rc,
  sync::{mpsc, Arc, Mutex},
  thread,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::DebugSettings, ActorSystem, WeakActorSystem},
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    error::ActorCreationError,
    logging::{Debug as DebugEvent, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers},
  event::EventClass,
  message::Message,
  routing::{
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/impl/pool_cell_watch_impl.qnt";
const SEED: &str = "0x3052";
const SAMPLES: usize = 30;
const STEPS: usize = 14;
const ROUTEES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum PoolPhase {
  NoPool,
  Starting,
  Open,
  Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Life {
  NotMade,
  Running,
  Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Early {
  NotSent,
  Held,
  Delivered,
  Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Taken,
  Conflict,
  CellOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum LastNotice {
  NoNotice,
  Confirmed,
  Unconfirmed,
  OwnMessage,
}

/// What can be seen from outside. The `link` of the model is the table of the watcher's cell,
/// which shows in `answer` and `notice`, and `kept` is the contract state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  pool: PoolPhase,
  found: bool,
  routee: Life,
  routee_watched: bool,
  early: Early,
  stray_notices: usize,
  subject: Life,
  subject_watched: bool,
  answer: Answer,
  notice: LastNotice,
  watcher_failures: usize,
}

/// What the actors and the event stream have reported.
#[derive(Default)]
struct Reports {
  /// The lifecycle events, with the actor in front.
  lifecycle: Vec<String>,
  stray_notices: usize,
  early_lost: bool,
  early_delivered: bool,
  /// What each routee has as `context.parent`.
  heads: Vec<ActorRef>,
  watchers_made: usize,
  notice: Option<LastNotice>,
  answer: Option<Answer>,
}

type SharedReports = Arc<Mutex<Reports>>;

impl Reports {
  /// Whether the last event about a watch of `actor` says that it is watched.
  fn is_watched(&self, actor: &str) -> bool {
    let watched = format!("{actor} now watched by");
    let left = format!("{actor} no longer watched by");
    let last = self.lifecycle.iter().rev().find(|event| event.contains(&watched) || event.contains(&left));
    last.is_some_and(|event| event.contains(&watched))
  }
}

struct EarlyMessage;

struct Routed(SharedReports);

impl Actor for Routed {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<EarlyMessage>() {
      self.0.lock().unwrap().early_delivered = true;
    }
    Ok(())
  }
}

/// Stops the start of the pool behind the watches of its routees until the test lets it go on.
struct HeldStart {
  entered: mpsc::Sender<Vec<ActorRef>>,
  succeeds: Mutex<mpsc::Receiver<bool>>,
}

impl Resizer for HeldStart {
  fn is_time_for_resize(&self, message_counter: u64) -> result::Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> result::Result<i32, ActorError> {
    let routees = current_routees.iter().map(|routee| match routee {
      | Routee::ActorRef(routee) => routee.clone(),
      | other => panic!("a pool makes its own routees: {other:?}"),
    });
    self.entered.send(routees.collect()).unwrap();
    if self.succeeds.lock().unwrap().recv().unwrap() {
      Ok(0)
    } else {
      Err(ActorError::message("the initial resize fails"))
    }
  }
}

struct CreatePool {
  pool: Props,
  created: mpsc::Sender<PoolPhase>,
}

struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(command) = message.downcast_ref::<CreatePool>() else { return Ok(()) };
    let pool = match context.actor_of(command.pool.clone(), "pool") {
      | Ok(_) => PoolPhase::Open,
      | Err(ActorCreationError::Configuration(_)) => PoolPhase::Refused,
      | Err(other) => panic!("unexpected refusal: {other:?}"),
    };
    command.created.send(pool).unwrap();
    Ok(())
  }
}

enum WatcherCommand {
  WatchWithMessage(ActorRef),
  WatchDirectly(ActorRef),
}

#[derive(Clone, PartialEq)]
struct SubjectGone;

struct Watcher(SharedReports);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<WatcherCommand>() {
      match command {
        | WatcherCommand::WatchWithMessage(subject) => {
          context.watch_with(subject, SubjectGone);
        },
        | WatcherCommand::WatchDirectly(subject) => {
          let answer = watch_directly(&context.system(), &context.self_ref(), subject);
          self.0.lock().unwrap().answer = Some(answer);
        },
      }
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      let notice = if notice.existence_confirmed() { LastNotice::Confirmed } else { LastNotice::Unconfirmed };
      self.0.lock().unwrap().notice = Some(notice);
    } else if message.is::<SubjectGone>() {
      self.0.lock().unwrap().notice = Some(LastNotice::OwnMessage);
    }
    Ok(())
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

fn watch_directly(system: &WeakActorSystem, watcher: &ActorRef, subject: &ActorRef) -> Answer {
  match system.watch_directly(watcher, subject) {
    | Ok(true) => Answer::Taken,
    | Ok(false) => Answer::CellOut,
    | Err(_) => Answer::Conflict,
  }
}

fn recording_system(reports: &SharedReports) -> ActorSystem {
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty()
    .and(DebugSettings::defaults().with_lifecycle(true))
    .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  let mut system = ActorSystem::with_setup("PoolCellWatch", Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Debug);
  let reports = Arc::clone(reports);
  let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
    let mut reports = reports.lock().unwrap();
    if let Some(event) = message.downcast_ref::<DebugEvent>() {
      let text = event.message().map(|text| format!("{} {text}", event.log_source()));
      reports.lifecycle.extend(text);
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      reports.stray_notices += usize::from(letter.message().is::<Terminated>());
    } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      reports.early_lost |= letter.message().is::<EarlyMessage>();
    }
  });
  for class in
    [EventClass::of::<DebugEvent>(), EventClass::of::<SuppressedDeadLetter>(), EventClass::of::<DeadLetter>()]
  {
    assert!(system.event_stream().subscribe(Some(recorder.clone()), class));
  }
  system
}

/// The start of a pool that waits in its initial resize, on a thread of its own.
struct Start {
  succeeds: mpsc::Sender<bool>,
  created: mpsc::Receiver<PoolPhase>,
  runner: thread::JoinHandle<()>,
}

impl Start {
  fn end(self, succeeds: bool) -> PoolPhase {
    self.succeeds.send(succeeds).unwrap();
    self.runner.join().unwrap();
    self.created.recv().unwrap()
  }
}

struct Scene {
  system: ActorSystem,
  reports: SharedReports,
  parent: ActorRef,
  watcher: ActorRef,
  subject: ActorRef,
  routees: Vec<ActorRef>,
  start: Option<Start>,
  pool: PoolPhase,
  early_sent: bool,
}

impl Scene {
  fn new() -> Self {
    let reports = SharedReports::default();
    let mut system = recording_system(&reports);
    let on_caller = |props: Props| props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    let parent = system.actor_of_named(on_caller(Props::new(|| Parent)), "parent").unwrap();
    let subject = system.actor_of_named(on_caller(Props::new(|| Idle)), "subject").unwrap();
    let watcher = Props::new({
      let reports = Arc::clone(&reports);
      move || {
        reports.lock().unwrap().watchers_made += 1;
        Watcher(Arc::clone(&reports))
      }
    });
    let watcher = system.actor_of_named(watcher, "watcher").unwrap();
    system.run_until_idle();
    Self {
      system,
      reports,
      parent,
      watcher,
      subject,
      routees: Vec::new(),
      start: None,
      pool: PoolPhase::NoPool,
      early_sent: false,
    }
  }

  fn start_pool(&mut self) {
    let (entered, has_entered) = mpsc::channel();
    let (succeeds, may_go_on) = mpsc::channel();
    let (created, has_created) = mpsc::channel();
    let reports = Arc::clone(&self.reports);
    let routee = Props::with_context(move |context| {
      reports.lock().unwrap().heads.push(context.parent());
      Routed(Arc::clone(&reports))
    });
    let resizer = HeldStart { entered, succeeds: Mutex::new(may_go_on) };
    let config = RouterConfig::new(PoolKind::RoundRobin, ROUTEES).with_resizer(resizer);
    let pool = routee.with_dispatcher(CALLING_THREAD_DISPATCHER_ID).with_router(config);
    let (parent, no_sender) = (self.parent.clone(), self.system.dead_letters());
    let runner = thread::spawn(move || parent.tell(CreatePool { pool, created }, no_sender));
    self.routees = has_entered.recv().expect("the initial resize begins");
    self.start = Some(Start { succeeds, created: has_created, runner });
    self.pool = PoolPhase::Starting;
  }

  fn head(&self) -> ActorRef {
    self.reports.lock().unwrap().heads[0].clone()
  }

  fn end_start(&mut self, succeeds: bool) {
    self.pool = self.start.take().expect("the pool starts").end(succeeds);
  }

  fn end(&self, actor: &ActorRef) {
    actor.tell(PoisonPill, self.system.dead_letters());
    assert!(actor.is_mailbox_closed(), "an actor on the calling thread ends at once");
  }

  fn command(&mut self, command: WatcherCommand) {
    self.watcher.tell(command, self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn answered(&self, answer: Answer) {
    self.reports.lock().unwrap().answer = Some(answer);
  }

  fn watch_directly(&self) {
    self.answered(watch_directly(&self.system.downgrade(), &self.watcher, &self.subject));
  }

  fn unwatch_directly(&self) {
    let taken = self.system.downgrade().unwatch_directly(&self.watcher, &self.subject);
    self.answered(if taken { Answer::Taken } else { Answer::CellOut });
  }

  fn play(&mut self, action: &str) -> Result {
    match action {
      | "startPool" | "mutantQueueWatchAfterInstall" | "mutantPublishBeforeRoutees" => self.start_pool(),
      | "endRoutee" => self.end(&self.routees[1]),
      | "tellPool" | "mutantLosesEarlyMessage" => {
        self.head().tell(EarlyMessage, self.system.dead_letters());
        self.early_sent = true;
      },
      | "finishStart" => self.end_start(true),
      | "refuseStart" | "mutantRefusalAnswersWatches" => self.end_start(false),
      | "watchDirectly" | "mutantTestRefWatchByMessage" | "mutantConflictFailsWatcher" => self.watch_directly(),
      | "unwatchDirectly" | "mutantTestRefUnwatchByMessage" => self.unwatch_directly(),
      | "watchInRun" | "mutantRunWatchIsTaken" => self.command(WatcherCommand::WatchDirectly(self.subject.clone())),
      | "watchWithMessage" => self.command(WatcherCommand::WatchWithMessage(self.subject.clone())),
      | "endSubject" => self.end(&self.subject),
      | "runWatcher" => self.system.run_until_idle(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> ModelState {
    let life = |actor: &ActorRef| if actor.is_mailbox_closed() { Life::Ended } else { Life::Running };
    let head = self.reports.lock().unwrap().heads.first().cloned();
    let found = head.is_some_and(|head| self.system.resolve_actor_ref(&head.path()) == head);
    let reports = self.reports.lock().unwrap();
    ModelState {
      pool: self.pool,
      found,
      routee: self.routees.get(1).map_or(Life::NotMade, life),
      routee_watched: ["pool/$a", "pool/$b"].iter().all(|routee| reports.is_watched(routee)),
      early: match (self.early_sent, reports.early_lost, reports.early_delivered) {
        | (false, ..) => Early::NotSent,
        | (true, true, _) => Early::Lost,
        | (true, false, true) => Early::Delivered,
        | (true, false, false) => Early::Held,
      },
      stray_notices: reports.stray_notices,
      subject: life(&self.subject),
      subject_watched: reports.is_watched("user/subject"),
      answer: reports.answer.unwrap_or(Answer::NotAsked),
      notice: reports.notice.unwrap_or(LastNotice::NoNotice),
      watcher_failures: reports.watchers_made - 1,
    }
  }
}

impl Drop for Scene {
  /// Lets a start that still waits end, so that its thread does not outlive the walk.
  fn drop(&mut self) {
    if let Some(start) = self.start.take() {
      start.end(true);
    }
  }
}

fn first_differing_field(model: &ModelState, real: &ModelState) -> Option<&'static str> {
  let fields = [
    ("pool", model.pool == real.pool),
    ("found", model.found == real.found),
    ("routee", model.routee == real.routee),
    ("routeeWatched", model.routee_watched == real.routee_watched),
    ("early", model.early == real.early),
    ("strayNotices", model.stray_notices == real.stray_notices),
    ("subject", model.subject == real.subject),
    ("subjectWatched", model.subject_watched == real.subject_watched),
    ("answer", model.answer == real.answer),
    ("notice", model.notice == real.notice),
    ("watcherFailures", model.watcher_failures == real.watcher_failures),
  ];
  fields.into_iter().find_map(|(field, same)| (!same).then_some(field))
}

/// The first step of a walk at which the system is not in the state of the model.
#[derive(Debug)]
#[expect(dead_code, reason = "the failure message of the replay prints the states")]
struct Divergence {
  action: String,
  field: &'static str,
  model: ModelState,
  real: ModelState,
}

#[derive(Debug, Default)]
struct Walks {
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

impl Walks {
  /// Compares until the first divergence of a walk. Later steps of the walk follow from it.
  fn compare(&mut self, model: &ModelState, real: &ModelState) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    if let Some(field) = first_differing_field(model, real) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field, model: *model, real: *real });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(ModelState),
  Real(ModelState, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

#[derive(Default)]
struct PoolCellWatchDriver {
  scene: Option<Scene>,
  walks: Rc<RefCell<Walks>>,
}

impl State<PoolCellWatchDriver> for Side {
  fn from_driver(driver: &PoolCellWatchDriver) -> Result<Self> {
    let scene = driver.scene.as_ref().expect("a walk begins with `init`");
    Ok(Self::Real(scene.observe(), Rc::clone(&driver.walks)))
  }
}

impl ReplayDriver for PoolCellWatchDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.walks.borrow_mut().action = action.to_owned();
    if action == "init" {
      self.walks.borrow_mut().diverged = false;
      self.scene = Some(Scene::new());
      return Ok(());
    }
    self.scene.as_mut().expect("a walk begins with `init`").play(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolCellWatchDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = PoolCellWatchDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_cell_watch_matches_quint() {
  let walks = replay("step");
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for action in [
    "startPool",
    "endRoutee",
    "tellPool",
    "finishStart",
    "refuseStart",
    "watchDirectly",
    "unwatchDirectly",
    "watchInRun",
    "watchWithMessage",
    "endSubject",
    "runWatcher",
  ] {
    assert!(walks.compared.contains(action), "no walk reached `{action}`: {:?}", walks.compared);
  }
}

/// The broken step relation, and the action and the field where the system leaves it.
const MUTANTS: [(&str, (&str, &str)); 8] = [
  ("mutantQueueWatchAfterInstallStep", ("mutantQueueWatchAfterInstall", "routeeWatched")),
  ("mutantPublishBeforeRouteesStep", ("mutantPublishBeforeRoutees", "found")),
  ("mutantRefusalAnswersWatchesStep", ("mutantRefusalAnswersWatches", "strayNotices")),
  ("mutantLosesEarlyMessageStep", ("mutantLosesEarlyMessage", "early")),
  ("mutantTestRefWatchByMessageStep", ("mutantTestRefWatchByMessage", "subjectWatched")),
  ("mutantConflictFailsWatcherStep", ("mutantConflictFailsWatcher", "answer")),
  ("mutantTestRefUnwatchByMessageStep", ("mutantTestRefUnwatchByMessage", "subjectWatched")),
  ("mutantRunWatchIsTakenStep", ("mutantRunWatchIsTaken", "answer")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_cell_watch_rejects_mutants() {
  for (step, expected) in MUTANTS {
    let found = replay(step).found;
    assert!(!found.is_empty(), "{step}: no walk left the model at {expected:?}");
    for divergence in &found {
      assert_eq!((divergence.action.as_str(), divergence.field), expected, "{step}: {divergence:#?}");
    }
  }
}
