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
//! `takeEnd` stops its run where its mailbox is about to get the notice of the end.
//!
//! The pool has an actor system of its own. A step can end that by force while the pool
//! starts, which is how a parent can refuse a pool that it has asked for (#102).

use core::result;
use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io,
  rc::Rc,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{
      configuration::DebugSettings, coordinated_shutdown::settings::CoordinatedShutdownSettings, ActorSystem,
      WeakActorSystem,
    },
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics},
    error::ActorCreationError,
    logging::{Debug as DebugEvent, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherConfig, DispatcherKind, Dispatchers,
  },
  event::EventClass,
  message::{Envelope, Message},
  routing::{
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_kit_extension::TestTimeFactor};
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
const WATCHER_MAILBOX: &str = "held-notice";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum PoolPhase {
  NoPool,
  Starting,
  Started,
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

/// Says that a routee has the early message, and keeps it until the test lets it go on.
struct HeldRouting {
  entered: mpsc::Sender<()>,
  may_go_on: mpsc::Receiver<()>,
}

/// The hold for the early message, if a step asks for one.
type NextRouting = Arc<Mutex<Option<HeldRouting>>>;

struct Routed {
  reports: SharedReports,
  hold: NextRouting,
}

impl Actor for Routed {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<EarlyMessage>() {
      self.reports.lock().unwrap().early_delivered = true;
      let hold = self.hold.lock().unwrap().take();
      if let Some(hold) = hold {
        hold.entered.send(()).unwrap();
        hold.may_go_on.recv().unwrap();
      }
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
      | Err(ActorCreationError::Configuration(_) | ActorCreationError::Spawn(_)) => PoolPhase::Refused,
      | Err(other) => panic!("unexpected refusal: {other:?}"),
    };
    command.created.send(pool).unwrap();
    Ok(())
  }
}

enum WatcherCommand {
  WatchWithMessage(ActorRef),
  WatchDirectly(ActorRef),
  UnwatchDirectly(ActorRef),
  /// Says that the watcher handles a message, and goes on doing so until it is told to end.
  Stay {
    entered: mpsc::Sender<()>,
    may_end: Mutex<mpsc::Receiver<()>>,
  },
}

#[derive(Clone, PartialEq)]
struct SubjectGone;

struct Watcher(SharedReports);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<WatcherCommand>() {
      match command {
        | WatcherCommand::WatchWithMessage(subject) => {
          context.watch_with(subject, SubjectGone)?;
        },
        | WatcherCommand::WatchDirectly(subject) => {
          let answer = watch_directly(&context.system(), &context.self_ref(), subject);
          self.0.lock().unwrap().answer = Some(answer);
        },
        | WatcherCommand::UnwatchDirectly(subject) => {
          let answer = unwatch_directly(&context.system(), &context.self_ref(), subject);
          self.0.lock().unwrap().answer = Some(answer);
        },
        | WatcherCommand::Stay { entered, may_end } => {
          entered.send(()).unwrap();
          may_end.lock().unwrap().recv().unwrap();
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

/// Says that the mailbox of the watcher is about to get a notice, and holds it back.
struct Hold {
  entered: mpsc::Sender<()>,
  may_go_on: mpsc::Receiver<()>,
}

/// The hold for the next notice, if a step asks for one.
type NextHold = Arc<Mutex<Option<Hold>>>;

struct HoldingQueue {
  inner: UnboundedQueue,
  hold: NextHold,
}

impl MessageQueue for HoldingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    let hold = self.hold.lock().unwrap().take();
    if let Some(hold) = hold {
      hold.entered.send(()).unwrap();
      hold.may_go_on.recv().unwrap();
    }
    self.inner.enqueue_classified(envelope)
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

struct HoldingFactory(NextHold);

impl MessageQueueFactory for HoldingFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(HoldingQueue { inner: UnboundedQueue::new(locks), hold: Arc::clone(&self.0) })
  }
}

/// A run of the watcher that waits in front of its mailbox, on a thread of its own.
struct Handover {
  go_on: mpsc::Sender<()>,
  runner: thread::JoinHandle<()>,
}

impl Handover {
  fn end(self) {
    self.go_on.send(()).unwrap();
    self.runner.join().unwrap();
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
    | Ok(()) => Answer::Taken,
    | Err(_) => Answer::Conflict,
  }
}

fn unwatch_directly(system: &WeakActorSystem, watcher: &ActorRef, subject: &ActorRef) -> Answer {
  system.unwatch_directly(watcher, subject);
  Answer::Taken
}

fn new_system(name: &str, hold: &NextHold) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  let mailbox = MailboxKind::Custom(Arc::new(HoldingFactory(Arc::clone(hold))), MailboxSemantics::Unbounded);
  settings
    .define_mailbox(WATCHER_MAILBOX, MailboxDefinition::new(None, None))
    .set_mailbox_kind(WATCHER_MAILBOX, mailbox);
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let limit = TestTimeFactor::from_env().dilated(Duration::from_millis(1));
  let setup = ActorSystemSetup::empty()
    .and(DebugSettings::defaults().with_lifecycle(true))
    .with_setup(settings)
    .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread))
    // A system that cannot end, because a pool starts in it, is ended by force after this time.
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit));
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Debug);
  system
}

/// Makes a reference of `system` that writes the events of both systems into `reports`. It lives on
/// when the system of the pool is ended by force.
fn record_events(system: &mut ActorSystem, pools: &ActorSystem, reports: &SharedReports) {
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
  for events in [system.event_stream(), pools.event_stream()] {
    for class in
      [EventClass::of::<DebugEvent>(), EventClass::of::<SuppressedDeadLetter>(), EventClass::of::<DeadLetter>()]
    {
      assert!(events.subscribe(Some(recorder.clone()), class));
    }
  }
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
    self.filed()
  }

  /// Waits until the parent has the pool or its refusal.
  fn filed(self) -> PoolPhase {
    self.runner.join().unwrap();
    self.created.recv().unwrap()
  }
}

struct Scene {
  system: ActorSystem,
  /// The system of the pool, until a step ends it by force.
  pools: Option<ActorSystem>,
  reports: SharedReports,
  parent: ActorRef,
  watcher: ActorRef,
  subject: ActorRef,
  routees: Vec<ActorRef>,
  start: Option<Start>,
  next_routing: NextRouting,
  /// Lets the routee go on that keeps the early message.
  routing: Option<mpsc::Sender<()>>,
  /// The end of a routee whose notice waits for the pool to have routed what it held.
  ending: Option<thread::JoinHandle<()>>,
  hold: NextHold,
  handover: Option<Handover>,
  pool: PoolPhase,
  early_sent: bool,
}

impl Scene {
  fn new() -> Self {
    let reports = SharedReports::default();
    let hold = NextHold::default();
    let (mut system, mut pools) = (new_system("PoolCellWatch", &hold), new_system("PoolCellWatchPools", &hold));
    record_events(&mut system, &pools, &reports);
    let on_caller = |props: Props| props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    // A step ends the system while the parent makes the pool. On the calling thread that end would
    // wait for the turn of the parent (`CallingThreadDispatcher.scala:310-333`), which waits for the step.
    let parent = pools.actor_of_named(Props::new(|| Parent), "parent").unwrap();
    pools.run_until_idle();
    let subject = system.actor_of_named(on_caller(Props::new(|| Idle)), "subject").unwrap();
    let watcher = Props::new({
      let reports = Arc::clone(&reports);
      move || {
        reports.lock().unwrap().watchers_made += 1;
        Watcher(Arc::clone(&reports))
      }
    });
    let watcher = system.actor_of_named(watcher.with_mailbox(WATCHER_MAILBOX), "watcher").unwrap();
    system.run_until_idle();
    Self {
      system,
      pools: Some(pools),
      reports,
      parent,
      watcher,
      subject,
      routees: Vec::new(),
      start: None,
      next_routing: NextRouting::default(),
      routing: None,
      ending: None,
      hold,
      handover: None,
      pool: PoolPhase::NoPool,
      early_sent: false,
    }
  }

  fn start_pool(&mut self) {
    let (entered, has_entered) = mpsc::channel();
    let (succeeds, may_go_on) = mpsc::channel();
    let (created, has_created) = mpsc::channel();
    let (reports, next_routing) = (Arc::clone(&self.reports), Arc::clone(&self.next_routing));
    let routee = Props::with_context(move |context| {
      reports.lock().unwrap().heads.push(context.parent());
      Routed { reports: Arc::clone(&reports), hold: Arc::clone(&next_routing) }
    });
    let resizer = HeldStart { entered, succeeds: Mutex::new(may_go_on) };
    let config = RouterConfig::new(PoolKind::RoundRobin, ROUTEES).with_resizer(resizer);
    let pool = routee.with_dispatcher(CALLING_THREAD_DISPATCHER_ID).with_router(config);
    self.parent.tell(CreatePool { pool, created }, self.system.dead_letters());
    let pools = self.pools.as_ref().expect("the system of the pool runs").downgrade();
    let runner = thread::spawn(move || assert!(pools.run_one(), "the parent takes the command"));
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

  /// Lets the pool start and route what it held, and stops it where the routee has that message
  /// (`RepointableActorRef.scala:130-131`). The routee runs on the thread that starts the pool.
  fn route_held(&mut self) {
    let (entered, has_entered) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    *self.next_routing.lock().unwrap() = Some(HeldRouting { entered, may_go_on });
    self.start.as_ref().expect("the pool starts").succeeds.send(true).unwrap();
    has_entered.recv().expect("the routee gets the message");
    self.routing = Some(go_on);
    self.pool = PoolPhase::Started;
  }

  /// Lets the parent file the pool that has started (`dungeon/Children.scala:348`).
  fn file_pool(&mut self) {
    self.routing.take().expect("the routee keeps the message").send(()).unwrap();
    self.pool = self.start.take().expect("the pool starts").filed();
    if let Some(ending) = self.ending.take() {
      ending.join().unwrap();
    }
  }

  /// Ends the second routee. Its mailbox closes before it tells the pool
  /// (`dungeon/FaultHandling.scala:259-264`), and that waits while the pool routes what it held
  /// (`RepointableActorRef.scala:292-304`). So the routee then ends on a thread of its own.
  fn end_routee(&mut self) {
    let routee = &self.routees[1];
    if self.routing.is_none() {
      return self.end(routee);
    }
    self.ending = Some(thread::spawn({
      let (routee, sender) = (routee.clone(), self.system.dead_letters());
      move || routee.tell(PoisonPill, sender)
    }));
    let factor = TestTimeFactor::from_env();
    let deadline = Instant::now() + factor.dilated(Duration::from_secs(3));
    while !routee.is_mailbox_closed() {
      assert!(Instant::now() < deadline, "a routee ends while its pool routes what it held");
      thread::sleep(factor.dilated(Duration::from_millis(1)));
    }
  }

  /// Ends the system of the pool by force while the pool starts.
  fn refuse_filing(&mut self) {
    drop(self.pools.take().expect("the system of the pool runs"));
    // Hold the resize until the parent can no longer file the pool.
    // Waiting for `when_terminated` here would wait for the resize itself.
    let factor = TestTimeFactor::from_env();
    let deadline = Instant::now() + factor.dilated(Duration::from_secs(3));
    while !self.parent.is_mailbox_closed() {
      assert!(Instant::now() < deadline, "forced release did not close the parent mailbox");
      thread::sleep(factor.dilated(Duration::from_millis(1)));
    }
    self.end_start(true);
    assert!(self.routees.iter().all(ActorRef::is_mailbox_closed), "nobody else stops the routees");
  }

  /// Runs everything that waits in both systems.
  fn run(&mut self) {
    self.system.run_until_idle();
    if let Some(pools) = &mut self.pools {
      pools.run_until_idle();
    }
  }

  fn end(&self, actor: &ActorRef) {
    actor.tell(PoisonPill, self.system.dead_letters());
    assert!(actor.is_mailbox_closed(), "an actor on the calling thread ends at once");
  }

  fn command(&mut self, command: WatcherCommand) {
    self.watcher.tell(command, self.system.dead_letters());
    self.run();
  }

  /// Does `call` while the watcher handles a message on another thread. That message ends only
  /// after `call` has returned.
  fn beside_run(&mut self, call: fn(&WeakActorSystem, &ActorRef, &ActorRef) -> Answer) {
    let (entered, has_entered) = mpsc::channel();
    let (end, may_end) = mpsc::channel();
    let stay = WatcherCommand::Stay { entered, may_end: Mutex::new(may_end) };
    self.watcher.tell(stay, self.system.dead_letters());
    let weak = self.system.downgrade();
    let (system, watcher, subject) = (&mut self.system, &self.watcher, &self.subject);
    let answer = thread::scope(|scope| {
      scope.spawn(|| system.run_until_idle());
      has_entered.recv().expect("the watcher handles the message");
      let answer = call(&weak, watcher, subject);
      end.send(()).unwrap();
      answer
    });
    self.answered(answer);
  }

  /// Lets the watcher run until its mailbox is about to get the notice.
  fn take_end(&mut self) {
    let (entered, has_entered) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    *self.hold.lock().unwrap() = Some(Hold { entered, may_go_on });
    let (system, hold) = (self.system.downgrade(), Arc::clone(&self.hold));
    let runner = thread::spawn(move || {
      system.run_until_idle();
      // A hold that is left has seen no notice, and the step fails instead of waiting for ever.
      drop(hold.lock().unwrap().take());
    });
    has_entered.recv().expect("the watcher hands the notice to its mailbox");
    self.handover = Some(Handover { go_on, runner });
  }

  fn finish_handover(&mut self) {
    self.handover.take().expect("a notice is on its way").end();
    self.run();
  }

  fn answered(&self, answer: Answer) {
    self.reports.lock().unwrap().answer = Some(answer);
  }

  /// Does `call` while the watcher is at rest.
  fn at_rest(&self, call: fn(&WeakActorSystem, &ActorRef, &ActorRef) -> Answer) {
    self.answered(call(&self.system.downgrade(), &self.watcher, &self.subject));
  }

  fn play(&mut self, action: &str) -> Result {
    match action {
      | "startPool" | "mutantQueueWatchAfterInstall" | "mutantPublishBeforeRoutees" => self.start_pool(),
      | "endRoutee" | "mutantLateEndLeavesNotice" => self.end_routee(),
      | "tellPool" | "mutantLosesEarlyMessage" => {
        self.head().tell(EarlyMessage, self.system.dead_letters());
        self.early_sent = true;
      },
      | "finishStart" => self.end_start(true),
      | "routeHeld" | "mutantFileBeforeStart" => self.route_held(),
      | "filePool" => self.file_pool(),
      | "refuseStart" | "mutantRefusalAnswersWatches" => self.end_start(false),
      | "refuseFiling" | "mutantRefusedFilingLeavesNotices" => self.refuse_filing(),
      | "watchDirectly" | "mutantTestRefWatchByMessage" | "mutantConflictFailsWatcher" => self.at_rest(watch_directly),
      | "unwatchDirectly"
      | "mutantTestRefUnwatchByMessage"
      | "unwatchBesideHandover"
      | "mutantHandoverUnwatchIsLost" => self.at_rest(unwatch_directly),
      | "watchInRun" | "mutantRunWatchIsLost" => self.command(WatcherCommand::WatchDirectly(self.subject.clone())),
      | "unwatchInRun" => self.command(WatcherCommand::UnwatchDirectly(self.subject.clone())),
      | "watchBesideRun" => self.beside_run(watch_directly),
      | "unwatchBesideRun" | "mutantBesideRunUnwatchIsLost" => self.beside_run(unwatch_directly),
      | "watchWithMessage" => self.command(WatcherCommand::WatchWithMessage(self.subject.clone())),
      | "endSubject" => self.end(&self.subject),
      | "runWatcher" => self.run(),
      | "takeEnd" => self.take_end(),
      | "finishHandover" => self.finish_handover(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> ModelState {
    let life = |actor: &ActorRef| if actor.is_mailbox_closed() { Life::Ended } else { Life::Running };
    let head = self.reports.lock().unwrap().heads.first().cloned();
    let found =
      head.zip(self.pools.as_ref()).is_some_and(|(head, pools)| pools.resolve_actor_ref(&head.path()) == head);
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
  /// Lets a start or a run that still waits end, so that its thread does not outlive the walk.
  fn drop(&mut self) {
    if let Some(handover) = self.handover.take() {
      handover.end();
    }
    if self.routing.is_some() {
      self.file_pool();
    } else if let Some(start) = self.start.take() {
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
    // The model allows its next actions in a state that the system has left, so an action could wait
    // for a notice that never comes. The divergence is recorded, and the walk ends with it.
    if self.walks.borrow().diverged {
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
  let mut walks = replay("step");
  for step in ["handoverStep", "startStep"] {
    let more = replay(step);
    walks.found.extend(more.found);
    walks.compared.extend(more.compared);
  }
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for action in [
    "startPool",
    "endRoutee",
    "tellPool",
    "finishStart",
    "routeHeld",
    "filePool",
    "refuseStart",
    "refuseFiling",
    "watchDirectly",
    "unwatchDirectly",
    "watchInRun",
    "unwatchInRun",
    "watchBesideRun",
    "unwatchBesideRun",
    "watchWithMessage",
    "endSubject",
    "runWatcher",
    "takeEnd",
    "unwatchBesideHandover",
    "finishHandover",
  ] {
    assert!(walks.compared.contains(action), "no walk reached `{action}`: {:?}", walks.compared);
  }
}

/// The steps of a start alone, on the same system as the replay
/// (`RepointableActorRef.scala:130-131`, `dungeon/Children.scala:348`, #3141).
#[test]
fn a_pool_routes_what_it_held_before_others_find_it() {
  let mut scene = Scene::new();
  for (action, pool, found, early) in [
    ("startPool", PoolPhase::Starting, false, Early::NotSent),
    ("tellPool", PoolPhase::Starting, false, Early::Held),
    ("routeHeld", PoolPhase::Started, false, Early::Delivered),
    ("filePool", PoolPhase::Open, true, Early::Delivered),
  ] {
    scene.play(action).unwrap();
    let real = scene.observe();
    assert_eq!((real.pool, real.found, real.early), (pool, found, early), "{action}");
  }
}

/// The head runs while its parent has not filed it, and is filed afterwards.
#[test]
fn a_started_pool_runs_before_others_find_it() {
  let mut scene = Scene::new();
  for action in ["startPool", "tellPool", "routeHeld", "endRoutee", "watchInRun", "unwatchBesideRun"] {
    scene.play(action).unwrap();
    assert!(!scene.observe().found, "{action}");
  }
  let has_run = scene.reports.lock().unwrap().lifecycle.iter().any(|event| event.contains("/pool started ("));
  assert!(has_run, "the head has started: {:?}", scene.reports.lock().unwrap().lifecycle);
  scene.play("filePool").unwrap();
  let real = scene.observe();
  assert_eq!((real.pool, real.found, real.routee), (PoolPhase::Open, true, Life::Ended));
}

/// The interleaving of `unwatchBesideHandover` alone, on the same system as the replay.
#[test]
fn an_unwatch_beside_the_handover_of_a_notice_takes_it_back() {
  for (watch, untouched) in [("watchDirectly", LastNotice::Confirmed), ("watchWithMessage", LastNotice::OwnMessage)] {
    for (unwatch, expected) in [(None, untouched), (Some("unwatchBesideHandover"), LastNotice::NoNotice)] {
      let mut scene = Scene::new();
      for action in [watch, "endSubject", "takeEnd"].into_iter().chain(unwatch).chain(["finishHandover"]) {
        scene.play(action).unwrap();
      }
      assert_eq!(scene.observe().notice, expected, "{watch}, then {unwatch:?}");
    }
  }
}

/// The broken step relation, and the action and the field where the system leaves it.
const MUTANTS: [(&str, (&str, &str)); 13] = [
  ("mutantQueueWatchAfterInstallStep", ("mutantQueueWatchAfterInstall", "routeeWatched")),
  ("mutantPublishBeforeRouteesStep", ("mutantPublishBeforeRoutees", "found")),
  ("mutantFileBeforeStartStep", ("mutantFileBeforeStart", "found")),
  ("mutantRefusalAnswersWatchesStep", ("mutantRefusalAnswersWatches", "strayNotices")),
  ("mutantLateEndLeavesNoticeStep", ("mutantLateEndLeavesNotice", "strayNotices")),
  ("mutantRefusedFilingLeavesNoticesStep", ("mutantRefusedFilingLeavesNotices", "strayNotices")),
  ("mutantLosesEarlyMessageStep", ("mutantLosesEarlyMessage", "early")),
  ("mutantTestRefWatchByMessageStep", ("mutantTestRefWatchByMessage", "subjectWatched")),
  ("mutantConflictFailsWatcherStep", ("mutantConflictFailsWatcher", "answer")),
  ("mutantTestRefUnwatchByMessageStep", ("mutantTestRefUnwatchByMessage", "subjectWatched")),
  ("mutantRunWatchIsLostStep", ("mutantRunWatchIsLost", "subjectWatched")),
  ("mutantBesideRunUnwatchIsLostStep", ("mutantBesideRunUnwatchIsLost", "subjectWatched")),
  ("mutantHandoverUnwatchIsLostStep", ("finishHandover", "notice")),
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
