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

//! Replays `specs/actor_creation.qnt` on a real [`Executor`] that creates a
//! child on a thread of its own.
//!
//! The creator's thread stops where the creation calls code of the user, and
//! the replay lets it go on, or throw, as the next step says:
//!
//! | step | where the creator's call is after it |
//! |---|---|
//! | `Reserve` | in the factory that makes the queue of the child, or it has returned an error |
//! | `Refuse` | the factory has thrown, and the call has returned an error |
//! | `Show` | in `register` of the dispatcher's interceptor, or it has returned an error |
//! | `Start` | it has returned the child |
//! | `Throw` | `register` has thrown, and the call has unwound |
//!
//! The replay's own thread does the rest: another creation asks for the name,
//! somebody sends to the child or stops `/user`, and the pool runs its ticket.
//!
//! After each step the replay compares how far the creator is, who has the
//! name, what waits in the child's mailbox, and what became of the parent. A
//! child that somebody can find must have all it needs by then, so the replay
//! looks at it as soon as the creator, which has shown it, holds no lock.

use core::cell::RefCell;
use core::result;
use core::time::Duration;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::thread_local;

use fraktor_actor_kernel_domain::dispatch::mailbox::MailboxStatusWord;
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::pooled_ticket_test::{executor_set_up, HeldPool};
use super::*;
use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue};
use crate::kernel::dispatch::{Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_at, named_mbt_config, pick_bool, rejected_as_named, run_mbt, Rival,
  RivalLocks, TraceMutant,
};
use alloc::boxed::Box;

const SPEC: &str = "../../crates/actor/bundle/specs/actor_creation.qnt";
const SEED: &str = "0x2439";
const SAMPLES: usize = 500;
const STEPS: usize = 9;
const CHILD: &str = "child";
/// The mailbox of the child.
const STOPS_THE_CREATOR: &str = "stops-the-creator";
/// How long the creator gets to its next stop.
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Creator {
  Begins,
  Builds,
  Registers,
  Done,
  Refused,
  Threw,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Name {
  Free,
  Reserved,
  TheChild,
  AnotherChild,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Parent {
  Lives,
  WaitsForTheChild,
  Ended,
}

/// What the other creation got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
  NotAsked,
  TheName,
  ARefusal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
  NotQueued,
  Queued,
  Handled,
  Lost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CreationState {
  creator: Creator,
  name: Name,
  in_table: bool,
  parent: Parent,
  other: Answer,
  create: Stage,
  suspends: Stage,
  message: Stage,
  stop: Stage,
  scheduled: bool,
}

impl<'de> Deserialize<'de> for CreationState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spec {
      creator: usize,
      name: usize,
      in_table: bool,
      parent: usize,
      other: usize,
      create: usize,
      suspends: usize,
      message: usize,
      stop: usize,
      scheduled: bool,
    }
    use Creator::{Begins, Builds, Done, Refused, Registers, Threw};
    let spec = Spec::deserialize(deserializer)?;
    let stage = |stage: usize| [Stage::NotQueued, Stage::Queued, Stage::Handled, Stage::Lost][stage];
    Ok(Self {
      creator: [Begins, Builds, Registers, Done, Refused, Threw][spec.creator],
      name: [Name::Free, Name::Reserved, Name::TheChild, Name::AnotherChild][spec.name],
      in_table: spec.in_table,
      parent: [Parent::Lives, Parent::WaitsForTheChild, Parent::Ended][spec.parent],
      other: [Answer::NotAsked, Answer::TheName, Answer::ARefusal][spec.other],
      create: stage(spec.create),
      suspends: stage(spec.suspends),
      message: stage(spec.message),
      stop: stage(spec.stop),
      scheduled: spec.scheduled,
    })
  }
}

/// Where the creator is.
enum Report {
  Builds,
  /// Its dispatcher registers this child.
  Registers(ActorRef),
  /// The creator's call is over, and has left the creator there.
  Ended(Creator),
}

/// What the creator does after a stop.
#[derive(PartialEq, Eq)]
enum Next {
  GoOn,
  Throw,
}

struct ThrownByTheUser;

/// What the creator's thread needs to stop.
struct Seat {
  reports: Sender<Report>,
  replies: Receiver<Next>,
}

thread_local! {
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
}

/// Stops the creator's thread until the replay replies, and lets every other
/// thread pass. Once the replay is over nobody replies, and the creator goes on.
fn stop_the_creator(at: Report) {
  let next = SEAT.with_borrow(|seat| match seat {
    | Some(Seat { reports, replies }) if reports.send(at).is_ok() => replies.recv().unwrap_or(Next::GoOn),
    | _ => Next::GoOn,
  });
  if next == Next::Throw {
    std_panic::resume_unwind(Box::new(ThrownByTheUser));
  }
}

struct StopsTheCreator;

impl MessageQueueFactory for StopsTheCreator {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    stop_the_creator(Report::Builds);
    Arc::new(UnboundedQueue::new(locks))
  }
}

impl MessageDispatcherInterceptor for StopsTheCreator {
  fn register(&self, actor: &ActorRef) {
    stop_the_creator(Report::Registers(actor.clone()));
  }
}

/// An actor that notes what happens to it.
#[derive(Clone, Default)]
struct Recorder {
  started: Arc<AtomicBool>,
  received: Arc<AtomicBool>,
  stopped: Arc<AtomicBool>,
}

impl Actor for Recorder {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.started.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.received.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// The thread that creates the child.
struct CreatorThread {
  thread: Option<JoinHandle<()>>,
  replies: Option<Sender<Next>>,
  reports: Receiver<Report>,
  is_at: Creator,
  child: Option<ActorRef>,
}

impl CreatorThread {
  /// Makes the creator call `create`, which tells whether there is a child, up
  /// to its first stop.
  fn start(create: impl FnOnce() -> bool + Send + 'static) -> Result<Self> {
    let ((reply, replies), (report, reports)) = (channel(), channel());
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { reports: report.clone(), replies }));
      let end = match std_panic::catch_unwind(std_panic::AssertUnwindSafe(create)) {
        | Ok(true) => Creator::Done,
        | Ok(false) => Creator::Refused,
        | Err(thrown) if thrown.is::<ThrownByTheUser>() => Creator::Threw,
        | Err(failure) => std_panic::resume_unwind(failure),
      };
      report.send(Report::Ended(end)).ok();
    });
    let mut creator = Self { thread: Some(thread), replies: Some(reply), reports, is_at: Creator::Begins, child: None };
    creator.wait()?;
    Ok(creator)
  }

  /// Lets the creator go on to its next stop, or throw.
  fn reply(&mut self, next: Next) -> Result {
    let is_stopped = matches!(self.is_at, Creator::Builds | Creator::Registers);
    if is_stopped && self.replies.as_ref().is_some_and(|replies| replies.send(next).is_ok()) {
      self.wait()
    } else {
      Err(mismatch("the creator is done before the model's").into())
    }
  }

  fn wait(&mut self) -> Result {
    let report = self.reports.recv_timeout(dilated(PATIENCE)).map_err(|_| mismatch("the creator gets to no stop"))?;
    self.is_at = match report {
      | Report::Builds => Creator::Builds,
      | Report::Registers(child) => {
        self.child = Some(child);
        Creator::Registers
      },
      | Report::Ended(end) => end,
    };
    Ok(())
  }
}

impl Drop for CreatorThread {
  /// Lets the creator go on without stops until its call has ended.
  fn drop(&mut self) {
    drop(self.replies.take());
    let ended = self.thread.take().expect("one drop").join();
    if let (Err(failure), false) = (ended, thread::panicking()) {
      std_panic::resume_unwind(failure);
    }
  }
}

/// A system in which a parent gets a child in the trace.
struct Creation {
  executor: Arc<Executor>,
  pool: HeldPool,
  parent: ActorRef,
  suspended: bool,
  creator: Option<CreatorThread>,
  records: Recorder,
  has_sent: bool,
  other: Answer,
  /// Set when somebody could find a child that was not complete.
  shown_too_early: Arc<AtomicBool>,
}

fn mismatch(what: &str) -> io::Error {
  io::Error::other(what)
}

fn is_queued(at: &ActorRef, message: fn(&SystemMessage) -> bool) -> bool {
  at.mailbox_endpoint().is_some_and(|mailbox| mailbox.queued_system_messages().iter().any(message))
}

impl Creation {
  fn new(suspended: bool) -> Self {
    let (rival, pool) = (Rival::default(), HeldPool::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(StopsTheCreator));
    let mut settings = DispatchSettings::new();
    let mailbox = MailboxKind::Custom(Arc::new(StopsTheCreator), MailboxSemantics::Unbounded);
    settings.set_mailbox_kind(STOPS_THE_CREATOR, mailbox);
    let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings);
    let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
    let executor = executor_set_up(None, "ActorCreation", &Arc::new(ChannelBoundary::new()), setup, locks);
    let parent = if suspended {
      executor.try_spawn_user(Props::new(Recorder::default), None).unwrap()
    } else {
      executor.user_guardian().clone()
    };
    while pool.run_next() {}
    if suspended {
      executor.mailbox_of(&parent).unwrap().suspend();
    }
    let shown_too_early = Arc::new(AtomicBool::new(false));
    let (system, creator, too_early) = (Arc::downgrade(&executor), parent.clone(), Arc::clone(&shown_too_early));
    *rival.lock().unwrap() = Some(Box::new(move || {
      let system = system.upgrade().expect("whoever takes a lock holds the system");
      let Some(child) = system.child_of(&creator, CHILD) else { return false };
      let is_complete = system.has_entry(&child)
        && is_queued(&child, |message| matches!(message, SystemMessage::Create))
        && (!suspended || is_queued(&child, |message| matches!(message, SystemMessage::Suspend)));
      too_early.store(!is_complete, Ordering::SeqCst);
      true
    }));
    let (records, other) = (Recorder::default(), Answer::NotAsked);
    Self { executor, pool, parent, suspended, creator: None, records, has_sent: false, other, shown_too_early }
  }

  fn reserve(&mut self) -> Result {
    let (executor, parent) = (Arc::clone(&self.executor), self.parent.clone());
    let (records, suspended) = (self.records.clone(), self.suspended);
    self.creator = Some(CreatorThread::start(move || {
      let props = Props::new(move || records.clone()).with_mailbox(STOPS_THE_CREATOR);
      let created = if suspended {
        executor.spawn_named_child(&parent, props, CHILD)
      } else {
        executor.try_spawn_user(props, Some(CHILD))
      };
      created.is_ok()
    })?);
    Ok(())
  }

  /// Lets the creator go on to its next stop, or throw.
  fn creator_goes(&mut self, next: Next) -> Result {
    self.creator.as_mut().ok_or_else(|| mismatch("the creator has not begun"))?.reply(next)?;
    if self.shown_too_early.load(Ordering::SeqCst) {
      return Err(mismatch("others find a child without its `Create`, its suspends or its entry").into());
    }
    Ok(())
  }

  fn ask(&mut self) {
    if self.executor.try_spawn_user(Props::new(Recorder::default), Some(CHILD)).is_ok() {
      self.other = Answer::TheName;
      while self.pool.run_next() {}
    } else {
      self.other = Answer::ARefusal;
    }
  }

  fn send(&mut self) -> Result {
    let child = self.child().ok_or_else(|| mismatch("nobody finds the child"))?;
    child.tell("message", child.no_sender());
    self.has_sent = true;
    Ok(())
  }

  fn run(&self) -> Result {
    if self.pool.run_next() {
      Ok(())
    } else {
      Err(mismatch("no run of the child waits for a thread").into())
    }
  }

  fn child(&self) -> Option<&ActorRef> {
    self.creator.as_ref()?.child.as_ref()
  }

  fn who_has_the_name(&self) -> Name {
    let (tree, parent) = (self.executor.actor_tree(), self.parent.path());
    match tree.child_of(&parent, CHILD) {
      | Some(found) if Some(&found) == self.child() => Name::TheChild,
      | Some(_) => Name::AnotherChild,
      | None if tree.has_child_name(&parent, CHILD) => Name::Reserved,
      | None => Name::Free,
    }
  }

  /// Tells what became of the parent. The end of `/user` brings the one of the
  /// system.
  fn state_of_the_parent(&self) -> Parent {
    let (is_stopping, brings_the_end) = self
      .executor
      .inner
      .with(|s| (s.lifecycle.is_user_guardian_stopping(), s.lifecycle.is_reserved() || s.lifecycle.end().is_some()));
    if brings_the_end || self.executor.is_terminated() {
      Parent::Ended
    } else if is_stopping {
      Parent::WaitsForTheChild
    } else {
      Parent::Lives
    }
  }

  fn stage_of(&self, message: fn(&SystemMessage) -> bool, is_handled: bool) -> Stage {
    if self.child().is_some_and(|child| is_queued(child, message)) {
      Stage::Queued
    } else if is_handled {
      Stage::Handled
    } else {
      Stage::NotQueued
    }
  }

  fn stage_of_the_message(&self, mailbox: Option<&Arc<Mailbox<ActorCell>>>) -> Stage {
    if !self.has_sent {
      Stage::NotQueued
    } else if mailbox.is_some_and(|mailbox| mailbox.number_of_messages() > 0) {
      Stage::Queued
    } else if self.records.received.load(Ordering::SeqCst) {
      Stage::Handled
    } else {
      Stage::Lost
    }
  }
}

impl State<CreationDriver> for CreationState {
  fn from_driver(driver: &CreationDriver) -> Result<Self> {
    let creation = driver.0.as_ref().ok_or_else(|| mismatch("the trace has not begun"))?;
    let mailbox = creation.child().and_then(ActorRef::mailbox_endpoint);
    let (has_started, has_stopped) = (&creation.records.started, &creation.records.stopped);
    let is_suspended = mailbox.is_some_and(|mailbox| mailbox.suspend_count() > 0);
    let status = mailbox.map(|mailbox| MailboxStatusWord::from_raw(mailbox.current_status()));
    Ok(Self {
      creator: creation.creator.as_ref().map_or(Creator::Begins, |creator| creator.is_at),
      name: creation.who_has_the_name(),
      in_table: creation.child().is_some_and(|child| creation.executor.has_entry(child)),
      parent: creation.state_of_the_parent(),
      other: creation.other,
      create: creation.stage_of(|message| matches!(message, SystemMessage::Create), has_started.load(Ordering::SeqCst)),
      suspends: creation.stage_of(|message| matches!(message, SystemMessage::Suspend), is_suspended),
      message: creation.stage_of_the_message(mailbox),
      stop: creation
        .stage_of(|message| matches!(message, SystemMessage::Terminate), has_stopped.load(Ordering::SeqCst)),
      scheduled: status.is_some_and(MailboxStatusWord::is_scheduled),
    })
  }
}

#[derive(Default)]
struct CreationDriver(Option<Creation>);

impl Driver for CreationDriver {
  type State = CreationState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "Init" {
      self.0 = Some(Creation::new(pick_bool(step, "suspended")?));
      return Ok(());
    }
    let creation = self.0.as_mut().ok_or_else(|| mismatch("the trace has not begun"))?;
    match step.action_taken.as_str() {
      | "Reserve" => creation.reserve(),
      | "Show" | "Start" => creation.creator_goes(Next::GoOn),
      | "Refuse" | "Throw" => creation.creator_goes(Next::Throw),
      | "Ask" => {
        creation.ask();
        Ok(())
      },
      | "Send" => creation.send(),
      | "StopParent" => {
        creation.executor.stop(&creation.parent);
        Ok(())
      },
      | "Run" => creation.run(),
      | other => Err(mismatch(&format!("unexpected action `{other}` of the creation")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_creation_mbt() {
  for run in [
    "anEarlyMessageWaitsForTheStartTest",
    "aMessageAfterTheStartGetsARunTest",
    "aChildOfASuspendedParentTakesNoMessageTest",
    "aChildThatFailsToRegisterStartsWithTheNextMessageTest",
    "aSuspendStartsAChildThatFailsToRegisterTest",
    "aReservedNameIsRefusedTest",
    "aFailedCreationGivesTheNameBackTest",
    "aNameThatIsTakenIsRefusedTest",
    "aParentThatStopsDoesNotWaitForAReservationTest",
    "aParentThatStopsTakesAChildWithItThatHasNotStartedTest",
  ] {
    run_test(CreationDriver::default(), named_mbt_config(SPEC, run, SEED))
      .unwrap_or_else(|err| panic!("{run}: {err:#}"));
  }
  run_mbt("actor_creation_mbt", SPEC, None, SEED, SAMPLES, STEPS, CreationDriver::default());
}

// Negative controls: each mutant breaks one rule of the model, and the real
// creation must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_creation_mbt_rejects_each_mutant() {
  type Mutant = TraceMutant<'static, CreationState>;
  let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
  let controls = [
    (
      mutant("showBeforeCreateTest", "pure val replayMode = ShowBeforeCreate", |model, rust| {
        (model.create, rust.create) == (Stage::NotQueued, Stage::Queued)
      }),
      "Show",
    ),
    (
      mutant("showBeforeSuspendsTest", "pure val replayMode = ShowBeforeSuspends", |model, rust| {
        (model.suspends, rust.suspends) == (Stage::NotQueued, Stage::Queued)
      }),
      "Show",
    ),
    (
      mutant("showBeforeTheTableTest", "pure val replayMode = ShowBeforeTheTable", |model, rust| {
        (model.in_table, rust.in_table) == (false, true)
      }),
      "Show",
    ),
    (
      mutant("showWithoutALookTest", "pure val replayMode = ShowWithoutALook", |model, rust| {
        (model.creator, rust.creator) == (Creator::Registers, Creator::Refused)
      }),
      "Show",
    ),
    (
      mutant("suspendsBringNoRunTest", "pure val replayMode = SuspendsBringNoRun", |model, rust| {
        (model.scheduled, rust.scheduled) == (false, true)
      }),
      "Show",
    ),
    (
      mutant("startBringsNoRunTest", "pure val replayMode = StartBringsNoRun", |model, rust| {
        (model.scheduled, rust.scheduled) == (false, true)
      }),
      "Start",
    ),
    (
      mutant("throwBringsARunTest", "pure val replayMode = ThrowBringsARun", |model, rust| {
        (model.scheduled, rust.scheduled) == (true, false)
      }),
      "Throw",
    ),
    (
      mutant("keepTheNameTest", "pure val replayMode = KeepTheName", |model, rust| {
        (model.name, rust.name) == (Name::Reserved, Name::Free)
      }),
      "Refuse",
    ),
    (
      mutant("takeAReservedNameTest", "pure val replayMode = TakeAReservedName", |model, rust| {
        (model.other, rust.other) == (Answer::TheName, Answer::ARefusal)
      }),
      "Ask",
    ),
    (
      mutant("waitForAReservationTest", "pure val replayMode = WaitForAReservation", |model, rust| {
        (model.parent, rust.parent) == (Parent::WaitsForTheChild, Parent::Ended)
      }),
      "StopParent",
    ),
  ];
  assert_all_rejected(controls.iter().map(|(control, at)| {
    rejected_as_named(control.name, CreationDriver::default(), Some(*at), control.differs, |driver| {
      run_test(driver, named_mbt_config(SPEC, control.name, SEED))
    })
  }));
  assert_rejects_mutants_at("actor_creation", SPEC, None, (SEED, SAMPLES, STEPS), &controls, CreationDriver::default);
}
