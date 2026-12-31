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

//! Model-based tests that replay `specs/impl/actor_liveness_impl.qnt` traces
//! against a real [`Executor`] via `quint-connect` (#2455, #2574).
//!
//! A worker thread runs the actor. It stops at each place of the model and
//! tells the driver where it is. The driver asks about the actor from its own
//! thread, while the run stands still and while it goes on to the next place.
//! No step waits for time to pass.
//!
//! | model | real executor |
//! |---|---|
//! | `parked`, `over` | the worker has left `run_until_idle`, and the mailbox is open or closed |
//! | `between` | stopped in `dequeue` of the actor's queue |
//! | `message` | stopped in `receive` |
//! | `hook` | stopped in `post_stop`, or in the drop of the actor's value behind it (#2480) |
//! | `stopped` | stopped at the first step of the end behind the last frame of the actor |
//! | `told` | stopped in a termination callback |
//! | `cutsOff` | `stop_all` of a system marked as fatal, on the driver's thread |
//! | `guardianEnds` | `stop` of the built-in `/user`, and a run of the system until it is idle |
//! | `live`, `guardianLive` | [`SharedTables::is_live`] of the actor and of `/user` |
//! | `guardianClosed` | the mailbox of `/user` |
//! | `guardianTold` | a termination callback got `/user` |
//! | `found` | [`SharedTables::resolve_actor_ref`] answers the actor for its path |
//! | `seen.actor` | what the driver has heard about the actor so far |

use alloc::{
  collections::BTreeSet,
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::{Cell, RefCell};
use core::result;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::io;
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::Mutex;
use std::thread;
use std::thread_local;
use std::time::Instant;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{ActorCell, Executor, SharedTables};
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef,
    actor_system::configuration::{FatalErrorSettings, SchedulerSettings},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    mailbox::Mailbox,
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  },
  message::{Envelope, Message},
  sync::Arc,
  tests::{
    assert_all_rejected, assert_rejects_mutants, assert_rejects_mutants_at, dilated, rejected_as_named, replay_mbt,
    run_mbt, run_mbt_with_step, ChannelBoundary, TraceMutant, UnwindCatcher,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/actor_liveness_impl.qnt";
const SEED: &str = "0x2455";
const SAMPLES: usize = 400;
const STEPS: usize = 20;
// The model's step without a forced end, and more traces for its rare turns.
const RUNNING_SYSTEM: (&str, usize) = ("stepOfARunningSystem", 1000);
const MAILBOX: &str = "actor-liveness-mailbox";

const PARKED: &str = "parked";
const BETWEEN: &str = "between";
const MESSAGE: &str = "message";
const HOOK: &str = "hook";
const STOPPED: &str = "stopped";
const TOLD: &str = "told";
const OVER: &str = "over";

/// How long a report that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LivenessState {
  actor: ActorState,
  guardian_closed: bool,
  guardian_told: bool,
  guardian_live: bool,
  seen: Seen,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Seen {
  actor: Answers,
}

/// What an asker has heard about the actor so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answers {
  said_ended: bool,
  end_taken_back: bool,
}

impl Answers {
  fn asked(self, live: bool) -> Self {
    Self { said_ended: self.said_ended || !live, end_taken_back: self.end_taken_back || (self.said_ended && live) }
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ActorState {
  at: String,
  queued: bool,
  mailbox_closed: bool,
  in_table: bool,
  held_by_parent: bool,
  live: bool,
  found: bool,
}

/// The worker's end of the channels to the driver.
struct Side {
  orders: Receiver<()>,
  reports: Sender<&'static str>,
}

thread_local! {
  /// Set on the worker only, so the driver passes every place.
  static SIDE: RefCell<Option<Rc<Side>>> = const { RefCell::new(None) };
  /// The actor whose `post_stop` has returned, until its last frame has ended.
  static STOPPING: RefCell<Option<ActorRef>> = const { RefCell::new(None) };
}

// Holds the worker at `place` until the driver lets it go on. A driver that is
// gone lets it pass every place, so that the worker ends.
fn stop_at(place: &'static str) {
  if let Some(side) = SIDE.with_borrow(Option::clone) {
    match side.reports.send(place) {
      | Ok(()) | Err(_) => {},
    }
    match side.orders.recv() {
      | Ok(()) | Err(_) => {},
    }
  }
}

struct StoppingQueue(UnboundedQueue);

impl MessageQueue for StoppingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.0.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    stop_at(BETWEEN);
    self.0.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.0.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.0.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.0.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.0.closes_on_drain()
  }
}

struct StoppingQueues;

impl MessageQueueFactory for StoppingQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(StoppingQueue(UnboundedQueue::new(locks)))
  }
}

struct StoppingCatcher;

impl FailureCatcher for StoppingCatcher {
  fn run(&self, work: &mut dyn FnMut()) -> RunOutcome {
    // The values of the actor go under this catcher too, in the frame of `post_stop`.
    let stopped = STOPPING.with_borrow_mut(|actor| actor.take_if(|actor| !runs_a_frame(actor)));
    if stopped.is_some_and(|actor| !actor.mailbox_is_closed()) {
      stop_at(STOPPED);
    }
    UnwindCatcher.run(work)
  }
}

fn runs_a_frame(actor: &ActorRef) -> bool {
  actor.actor_node().and_then(|node| node.activity()).is_some_and(|activity| activity.runs_frame())
}

/// Where the actor stands still at `hook`. The model has one place for both,
/// because the actor lives in both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LastCode {
  PostStop,
  /// The drop of its value, behind `post_stop`.
  DropOfItsValue,
}

struct StoppingActor(LastCode);

impl Drop for StoppingActor {
  // A forced end drops the value of an actor that has not stopped, too.
  fn drop(&mut self) {
    if self.0 == LastCode::DropOfItsValue && STOPPING.with_borrow(Option::is_some) {
      stop_at(HOOK);
    }
  }
}

impl Actor for StoppingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    stop_at(MESSAGE);
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if self.0 == LastCode::PostStop {
      stop_at(HOOK);
    }
    STOPPING.set(Some(context.self_ref()));
    Ok(())
  }
}

struct HoldParentActor {
  last_code: LastCode,
  child_tx: Sender<ActorRef>,
  entered_tx: Sender<()>,
  release_rx: Arc<Mutex<Option<Receiver<()>>>>,
}

impl Actor for HoldParentActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let last_code = self.last_code;
    let child_props = Props::new(move || StoppingActor(last_code)).with_mailbox(MAILBOX);
    let child = ctx.actor_of(child_props, "asked-about").expect("spawn child");
    drop(self.child_tx.send(child));
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    match self.entered_tx.send(()) {
      | Ok(()) | Err(_) => {},
    }
    if let Some(rx) = self.release_rx.lock().unwrap().take() {
      match rx.recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(())
  }
}

/// The thread that runs the actor.
struct Worker {
  orders: Sender<()>,
  reports: Receiver<&'static str>,
}

impl Worker {
  // The thread is left behind, not joined: closing its channel of orders ends
  // it.
  fn spawn(shared: Arc<SharedTables>) -> Self {
    let (orders, received) = mpsc::channel();
    let (sent, reports) = mpsc::channel();
    thread::spawn(move || {
      let side = Rc::new(Side { orders: received, reports: sent });
      SIDE.set(Some(Rc::clone(&side)));
      while side.orders.recv().is_ok() {
        shared.run_until_idle();
        match side.reports.send(PARKED) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    Self { orders, reports }
  }
}

/// How another thread asks whether an actor lives. The broken versions below
/// replace it.
type Question = fn(&SharedTables, &ActorRef) -> bool;

/// The steps that a replay took: the action, and the places of the run before
/// and after it.
type Reached = Rc<RefCell<BTreeSet<(String, &'static str, &'static str)>>>;

struct LivenessDriver {
  // Dropped first, so that the worker passes the places that are left.
  worker: Worker,
  parent_release: Option<Sender<()>>,
  parent_done: Option<Receiver<()>>,
  last_code: LastCode,
  question: Question,
  heard: Cell<Answers>,
  reached: Reached,
  executor: Executor,
  parent: ActorRef,
  actor: ActorRef,
  mailbox: Arc<Mailbox<ActorCell>>,
  guardian_told: Arc<AtomicBool>,
  at: &'static str,
}

impl Drop for LivenessDriver {
  fn drop(&mut self) {
    if let Some(tx) = self.parent_release.take() {
      match tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

impl LivenessDriver {
  fn new(last_code: LastCode, question: Question, reached: Reached) -> Self {
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "ActorLivenessMbt")));
    let executor = Executor::new_with_scheduler(
      root,
      Arc::new(ChannelBoundary::new()),
      SchedulerSettings::defaults(),
      Some(Arc::new(StoppingCatcher)),
      FatalErrorSettings::defaults(),
      false,
    );
    let mut mailboxes = DispatchSettings::new();
    mailboxes.set_mailbox_kind(MAILBOX, MailboxKind::Custom(Arc::new(StoppingQueues), MailboxSemantics::Unbounded));
    executor.set_dispatch_settings(mailboxes);
    let (child_tx, child_rx) = mpsc::channel();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    let parent = executor
      .try_spawn_user(
        Props::new(move || HoldParentActor {
          last_code,
          child_tx: child_tx.clone(),
          entered_tx: entered_tx.clone(),
          release_rx: Arc::clone(&release_rx),
        }),
        Some("parent"),
      )
      .expect("the parent is created");
    executor.run_until_idle();
    let actor = child_rx.recv().expect("the child is created");
    let guardian_told = Arc::new(AtomicBool::new(false));
    let (asked_key, guardian_key) = (actor.key(), executor.user_guardian().key());
    let told = Arc::clone(&guardian_told);
    executor.on_termination(move |ended| {
      if ended.key() == asked_key {
        stop_at(TOLD);
      } else if ended.key() == guardian_key {
        told.store(true, Ordering::SeqCst);
      }
    });
    // Hold parent inside `receive` on its own thread so DeathWatchNotification
    // waits until `parentRemoves` (#2607).
    parent.tell(1_u32, executor.dead_letters());
    let shared_for_parent = executor.shared_arc();
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
      shared_for_parent.run_until_idle();
      match done_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
    });
    entered_rx.recv_timeout(dilated(PATIENCE)).expect("parent entered receive");
    let mailbox = executor.mailbox_of(&actor).expect("a live actor has a mailbox");
    let worker = Worker::spawn(executor.shared_arc());
    Self {
      worker,
      parent_release: Some(release_tx),
      parent_done: Some(done_rx),
      last_code,
      question,
      heard: Cell::default(),
      reached,
      executor,
      parent,
      actor,
      mailbox,
      guardian_told,
      at: PARKED,
    }
  }

  /// Releases the parent so it handles `DeathWatchNotification` and removes the
  /// child's name from its children container.
  fn parent_removes(&mut self) -> Result {
    if let Some(tx) = self.parent_release.take() {
      tx.send(()).expect("the parent waits for this");
    }
    if let Some(rx) = self.parent_done.take() {
      rx.recv_timeout(dilated(PATIENCE))
        .map_err(|error| mismatch(format!("the parent worker did not finish: {error}")))?;
    }
    Ok(())
  }

  /// Stops `/user`, which first stops the parent, and lets the system run.
  fn guardian_ends(&self) {
    self.executor.stop(self.executor.user_guardian());
    self.executor.run_until_idle();
  }

  /// Asks whether the actor lives, and notes the answer.
  fn ask(&self) -> bool {
    let live = (self.question)(&self.executor, &self.actor);
    self.heard.set(self.heard.get().asked(live));
    live
  }

  /// Lets the run go on to its next place, and asks about the actor all the
  /// while: an answer that is wrong between two places counts too.
  fn go_on(&mut self) -> Result {
    self.worker.orders.send(()).map_err(|_| mismatch("the worker is gone".to_string()))?;
    let deadline = Instant::now() + dilated(PATIENCE);
    self.at = loop {
      self.ask();
      match self.worker.reports.try_recv() {
        | Ok(place) => break place,
        | Err(TryRecvError::Empty) if Instant::now() < deadline => thread::yield_now(),
        | Err(error) => return Err(mismatch(format!("the worker does not answer: {error}")).into()),
      }
    };
    Ok(())
  }

  fn place(&self) -> &'static str {
    if self.at == PARKED && self.mailbox.is_closed() {
      OVER
    } else {
      self.at
    }
  }
}

impl State<LivenessDriver> for LivenessState {
  fn from_driver(driver: &LivenessDriver) -> Result<Self> {
    let (executor, actor) = (&driver.executor, &driver.actor);
    let guardian = executor.user_guardian();
    Ok(Self {
      actor: ActorState {
        at: driver.place().to_string(),
        queued: driver.mailbox.has_messages(),
        mailbox_closed: driver.mailbox.is_closed(),
        in_table: executor.has_entry(actor),
        held_by_parent: executor.child_of(&driver.parent, actor.path().name()).as_ref() == Some(actor),
        live: driver.ask(),
        found: executor.resolve_actor_ref(&actor.path()) == *actor,
      },
      guardian_closed: guardian.mailbox_is_closed(),
      guardian_told: driver.guardian_told.load(Ordering::SeqCst),
      guardian_live: (driver.question)(executor, guardian),
      seen: Seen { actor: driver.heard.get() },
    })
  }
}

impl ReplayDriver for LivenessDriver {
  type State = LivenessState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let before = self.place();
    match action {
      | "init" => {
        *self = Self::new(self.last_code, self.question, Rc::clone(&self.reached));
        return Ok(());
      },
      | "sends" => self.actor.tell(1_u32, self.executor.dead_letters()),
      | "asksToStop" => self.executor.stop(&self.actor),
      | "cutsOff" => self.executor.force_release(),
      | "parentRemoves" => self.parent_removes()?,
      | "guardianEnds" => self.guardian_ends(),
      | "startsRun" | "takes" | "findsNothing" | "receiveReturns" | "postStopReturns" | "closes" | "leaves" => {
        self.go_on()?;
      },
      | _ => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    self.reached.borrow_mut().insert((action.to_string(), before, self.place()));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LivenessDriver {
  type State = LivenessState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_liveness_mbt() {
  for last_code in [LastCode::PostStop, LastCode::DropOfItsValue] {
    replays_the_life_of_an_actor(last_code);
  }
}

fn replays_the_life_of_an_actor(last_code: LastCode) {
  let reached = Reached::default();
  let driver = || LivenessDriver::new(last_code, SharedTables::is_live, Rc::clone(&reached));
  run_mbt("actor_liveness_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver());
  let (step, samples) = RUNNING_SYSTEM;
  run_mbt_with_step("actor_liveness_mbt of a running system", SPEC, step, SEED, samples, STEPS, driver());

  // The traces are random; the replay counts only when it took each step at
  // each place and to each place that the model knows.
  let wanted: [(&str, &[(&str, &str)]); 12] = [
    ("sends", &[(PARKED, PARKED), (BETWEEN, BETWEEN), (MESSAGE, MESSAGE), (HOOK, HOOK), (STOPPED, STOPPED)]),
    ("asksToStop", &[(PARKED, PARKED), (BETWEEN, BETWEEN), (MESSAGE, MESSAGE)]),
    ("startsRun", &[(PARKED, BETWEEN), (PARKED, HOOK)]),
    ("takes", &[(BETWEEN, MESSAGE)]),
    ("findsNothing", &[(BETWEEN, PARKED), (BETWEEN, HOOK), (BETWEEN, OVER)]),
    ("receiveReturns", &[(MESSAGE, BETWEEN), (MESSAGE, HOOK), (MESSAGE, OVER)]),
    ("postStopReturns", &[(HOOK, STOPPED), (HOOK, OVER)]),
    ("closes", &[(STOPPED, TOLD), (STOPPED, OVER)]),
    ("leaves", &[(TOLD, OVER)]),
    ("parentRemoves", &[(OVER, OVER)]),
    ("guardianEnds", &[(OVER, OVER)]),
    ("cutsOff", &[(PARKED, OVER), (BETWEEN, BETWEEN), (MESSAGE, MESSAGE), (HOOK, HOOK), (STOPPED, STOPPED)]),
  ];
  let reached = reached.borrow();
  let steps = wanted.iter().flat_map(|(action, places)| places.iter().map(move |(from, to)| (*action, *from, *to)));
  let missing: Vec<_> =
    steps.filter(|(action, from, to)| !reached.contains(&((*action).to_string(), from, to))).collect();
  assert!(missing.is_empty(), "no trace took these steps with the end in {last_code:?}: {missing:?}");
}

type Mutant = TraceMutant<'static, LivenessState>;

const QUESTION: &str = "pure def isLive(a: Actor): bool = (a.inTable and not(a.mailboxClosed)) or runsAFrame(a)";

fn driver() -> LivenessDriver {
  LivenessDriver::new(LastCode::PostStop, SharedTables::is_live, Reached::default())
}

// Negative controls: each mutant answers the question or ends the actor in
// another way, and the real executor leaves its traces at the named step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_liveness_mbt_rejects_each_mutant() {
  let bounds = (SEED, SAMPLES, STEPS);
  // The answer before #2455. It is wrong at the first message or after
  // `postStop`, whichever comes first.
  assert_rejects_mutants(
    "actor_liveness_mbt",
    SPEC,
    None,
    bounds,
    &[Mutant {
      name: "lives-in-its-mailbox-or-a-frame",
      from: QUESTION,
      to: "pure def isLive(a: Actor): bool = a.at == Parked or runsAFrame(a)",
      differs: |model, rust| !model.actor.live && rust.actor.live,
    }],
    driver,
  );
  assert_rejects_mutants_at(
    "actor_liveness_mbt",
    SPEC,
    None,
    bounds,
    &[
      // A forced end takes the life of an actor whose code still runs.
      (
        Mutant {
          name: "a-frame-does-not-count",
          from: QUESTION,
          to: "pure def isLive(a: Actor): bool = a.inTable and not(a.mailboxClosed)",
          differs: |model, rust| !model.actor.live && rust.actor.live,
        },
        "cutsOff",
      ),
      // An actor lives until it leaves the table.
      (
        Mutant {
          name: "lives-in-the-table",
          from: QUESTION,
          to: "pure def isLive(a: Actor): bool = a.inTable or runsAFrame(a)",
          differs: |model, rust| model.actor.live && !rust.actor.live && rust.actor.in_table,
        },
        "closes",
      ),
      // The others are told while the mailbox is open.
      (
        Mutant {
          name: "tells-before-the-close",
          from: "at: if (actor.mailboxClosed) Over else Told, mailboxClosed: true, queued: false",
          to: "at: if (actor.mailboxClosed) Over else Told, queued: false",
          differs: |model, rust| !model.actor.mailbox_closed && rust.actor.mailbox_closed && rust.actor.at == TOLD,
        },
        "closes",
      ),
      // The mailbox closes before `postStop`.
      (
        Mutant {
          name: "closes-before-post-stop",
          from: "becomes({ ...actor, at: if (actor.stopping) Hook else Between }),",
          to: "becomes({ ...actor, at: if (actor.stopping) Hook else Between, mailboxClosed: actor.stopping }),",
          differs: |model, rust| model.actor.mailbox_closed && !rust.actor.mailbox_closed && rust.actor.at == HOOK,
        },
        "startsRun",
      ),
      // A run looks at a request to stop only when no message is left.
      (
        Mutant {
          name: "a-stop-waits-behind-the-messages",
          from: "Over else if (actor.stopping) Hook else Between",
          to: "Over else Between",
          differs: |model, rust| model.actor.at == BETWEEN && rust.actor.at == HOOK,
        },
        "receiveReturns",
      ),
      // A run goes on after the system has ended under it.
      (
        Mutant {
          name: "a-run-that-was-cut-off-goes-on",
          from: "if (actor.mailboxClosed) Over else if (actor.stopping) Hook else Between",
          to: "if (actor.stopping) Hook else Between",
          differs: |model, rust| model.actor.at != OVER && rust.actor.at == OVER,
        },
        "receiveReturns",
      ),
      // A forced end leaves the actor in the table.
      (
        Mutant {
          name: "a-forced-end-keeps-the-table",
          from: "inTable: false, heldByParent: false }",
          to: "inTable: true, heldByParent: false }",
          differs: |model, rust| model.actor.in_table && !rust.actor.in_table,
        },
        "cutsOff",
      ),
      // Lookup before #2607 asks for a live actor instead of the parent's container.
      (
        Mutant {
          name: "lookup-asks-for-a-live-actor",
          from: "found: after.heldByParent }",
          to: "found: after.inTable and answer }",
          differs: |model, rust| !model.actor.found && rust.actor.found && rust.actor.held_by_parent,
        },
        "closes",
      ),
      // The answer before #2574: a guardian that runs has ended.
      (
        Mutant {
          name: "a-running-guardian-has-ended",
          from: "guardianLive' = true,",
          to: "guardianLive' = false,",
          differs: |model, rust| !model.guardian_live && rust.guardian_live && !rust.guardian_closed,
        },
        "init",
      ),
      // A guardian lives on after others were told of its end.
      (
        Mutant {
          name: "a-guardian-outlives-its-end",
          from: "asks(actor, actor.live, true, true, false),",
          to: "asks(actor, actor.live, true, true, true),",
          differs: |model, rust| model.guardian_live && !rust.guardian_live && rust.guardian_told,
        },
        "guardianEnds",
      ),
    ],
    driver,
  );
}

/// The question before #2455.
fn is_in_its_mailbox_or_a_frame(shared: &SharedTables, actor: &ActorRef) -> bool {
  shared.mailbox_of(actor).is_some_and(|mailbox| mailbox.has_cell()) || shared.is_running(actor)
}

/// The question of Pekko alone, where no end cuts a frame off.
fn has_an_open_mailbox(shared: &SharedTables, actor: &ActorRef) -> bool {
  shared.mailbox_of(actor).is_some_and(|mailbox| !mailbox.is_closed())
}

/// The question before #2574, which knew no guardian.
fn is_live_unless_a_guardian(shared: &SharedTables, actor: &ActorRef) -> bool {
  !shared.is_guardian(actor) && shared.is_live(actor)
}

fn is_in_the_table_or_a_frame(shared: &SharedTables, actor: &ActorRef) -> bool {
  shared.has_entry(actor) || shared.is_running(actor)
}

/// Takes the end back once the actor has left the table. A frame that is entered
/// behind the end does so for a moment (#2480).
fn comes_back_from_its_end(shared: &SharedTables, actor: &ActorRef) -> bool {
  shared.is_live(actor) || (!shared.has_entry(actor) && shared.is_live(shared.user_guardian()))
}

// Negative controls the other way round: the traces of the model itself, with
// answers that break one rule each.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_liveness_mbt_rejects_each_broken_question() {
  type Differs = fn(&LivenessState, &LivenessState) -> bool;
  let calls_a_live_actor_ended: Differs = |model, rust| model.actor.live && !rust.actor.live;
  // Between two places, or at one.
  let says_too_early_that_it_ended: Differs = |model, rust| !model.seen.actor.said_ended && rust.seen.actor.said_ended;
  let takes_what_it_said_back: Differs =
    |model, rust| !model.seen.actor.end_taken_back && rust.seen.actor.end_taken_back;
  let calls_an_ended_actor_live: Differs = |model, rust| !model.actor.live && rust.actor.live;
  let calls_a_running_guardian_ended: Differs =
    |model, rust| model.guardian_live && !rust.guardian_live && !rust.guardian_closed;
  let broken: [(&str, Question, Option<&str>, Differs); 5] = [
    ("in-its-mailbox-or-a-frame", is_in_its_mailbox_or_a_frame, None, says_too_early_that_it_ended),
    ("an-end-that-is-taken-back", comes_back_from_its_end, Some("leaves"), takes_what_it_said_back),
    ("an-open-mailbox", has_an_open_mailbox, Some("cutsOff"), calls_a_live_actor_ended),
    ("in-the-table-or-a-frame", is_in_the_table_or_a_frame, Some("closes"), calls_an_ended_actor_live),
    ("no-guardian", is_live_unless_a_guardian, Some("init"), calls_a_running_guardian_ended),
  ];
  assert_all_rejected(broken.into_iter().map(|(name, question, at, differs)| {
    let driver = LivenessDriver::new(LastCode::PostStop, question, Reached::default());
    rejected_as_named(name, driver, at, differs, |observed| {
      replay_mbt(name, SPEC, None, SEED, SAMPLES, STEPS, observed)
    })
  }));
}
