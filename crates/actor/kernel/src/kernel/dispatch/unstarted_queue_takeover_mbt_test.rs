// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/impl/unstarted_queue_takeover_impl.qnt` on the real mailbox of
//! a top-level actor (#2945, #4012).
//!
//! The guardian's turn is `Mailbox::build_unstarted_queue` with `Mailbox::point`
//! after it, on a thread that stops after each message it has put on the real
//! queue. A sender on its way is a `Mailbox::enqueue` on a thread that stops in
//! front of the first lock of the queue of the start, where it has read that the
//! real queue has not taken over.
//!
//! At `beginFailing` and `moveOnFailing` the real queue panics for the next message.
//! The guardian then stops inside the report of that send, where the replay can send,
//! close, and let the log handler panic (`reportThrows`).
//!
//! After each step the replay asks the mailbox for its messages. The queue of the
//! start gets its locks from `SectionLocks`, so the replay sees whether that look,
//! or the run before it, took one of them.
//!
//! `buffer`, `late` and `hand` are not compared, as nothing outside the queue can
//! tell them apart. `look` has the count of the first two. `unsent` is not compared
//! either, as nobody has these messages: they are missing from every other place.

use crate::kernel::actor::actor_ref::ActorRef;
use alloc::{
  boxed::Box,
  format,
  rc::Rc,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{cell::RefCell, fmt, mem, result};
use std::{
  collections::BTreeSet,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Mutex, OnceLock,
  },
};

use fraktor_actor_port::PanicPayload;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::queue_stops_test::{mismatch, stop, At, Stopping};
use super::{envelope, number, Mailbox};
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::dispatch::mailbox::{own_queue::Seat, MailboxCell, MailboxRun, Next, RunOutcome};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue};
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{pick_i64, pick_value, step_by_step, SectionLocks, Steps};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/unstarted_queue_takeover_impl.qnt";
const MAIN: &str = "unstarted_queue_takeover_impl";
const SEED: &str = "0x2945";
// How many walks a replay has, and how many steps a walk.
const WALKS: (usize, usize) = (100, 16);
const BROKEN_WALKS: (usize, usize) = (12, 10);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Host {
  CanBlock,
  CannotBlock,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Turn {
  Waiting,
  Moving,
  Reporting,
  Ended,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Factory {
  NotCalled,
  Built,
  Threw,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Sender {
  Nobody,
  AtTheLock(u32),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Look {
  waiting: usize,
  asks_the_start: bool,
}

/// What the replay compares, from a state of the model or from the mailbox.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  turn: Turn,
  factory: Factory,
  settled: bool,
  closed: bool,
  real: Vec<u32>,
  system: usize,
  sender: Sender,
  handled: Vec<u32>,
  dead: BTreeSet<u32>,
  reports: usize,
  look: Look,
}

impl Seen {
  fn fields(&self) -> [(&'static str, String); 11] {
    // The kernel's own queue, which a factory that throws leaves, shows only how many it holds.
    let real = if self.factory == Factory::Threw { format!("{}", self.real.len()) } else { format!("{:?}", self.real) };
    [
      ("turn", format!("{:?}", self.turn)),
      ("factory", format!("{:?}", self.factory)),
      ("settled", self.settled.to_string()),
      ("closed", self.closed.to_string()),
      ("real", real),
      ("system", self.system.to_string()),
      ("sender", format!("{:?}", self.sender)),
      ("handled", format!("{:?}", self.handled)),
      ("dead", format!("{:?}", self.dead)),
      ("reports", self.reports.to_string()),
      ("look", format!("{:?}", self.look)),
    ]
  }
}

type Dead = Arc<Mutex<BTreeSet<u32>>>;

/// Sends `message` as any sender does, and notes it when it comes back.
fn send_to(mailbox: &Mailbox<Receiver>, message: u32, dead: &Dead) {
  if let Err(refused) = mailbox.enqueue(envelope(message)) {
    dead.lock().unwrap().insert(number(&refused.into_one()));
  }
}

/// An actor that keeps the numbers of its messages. No system message may wait
/// while it handles one.
#[derive(Default)]
struct Receiver {
  handled: Vec<u32>,
}

impl MailboxCell for Receiver {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    assert!(!mailbox.has_system_messages(), "message {} comes before a system message", number(&envelope));
    self.handled.push(number(&envelope));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// What the log handler of the replay panics with.
const LOG_PANIC: &str = "the log handler panics";

/// The queue that the factory of the actor builds. The guardian stops in it after
/// each message, and sends what the replay left `inside`, as a queue of the user may.
/// It panics at the next message once `refuses` is set.
///
/// It is the log handler as well, where the guardian does the same with each report.
struct RealQueue {
  queue: UnboundedQueue,
  holds: Mutex<Vec<u32>>,
  refuses: AtomicBool,
  reported: Mutex<Vec<u32>>,
  log_panics: AtomicBool,
  inside: Mutex<Option<u32>>,
  mailbox: OnceLock<Weak<Mailbox<Receiver>>>,
  dead: Dead,
}

impl RealQueue {
  /// Stops the guardian `at` its place, and sends from there what the replay left `inside`.
  fn stop_and_send(&self, at: At) {
    while stop(at) {
      let Some(message) = self.inside.lock().unwrap().take() else { break };
      let mailbox = self.mailbox.get().and_then(Weak::upgrade).expect("the mailbox of the queue");
      send_to(&mailbox, message, &self.dead);
    }
  }

  /// Gets the report of a send that failed with the number of its message.
  fn report(&self, thrown: PanicPayload) {
    let message = *thrown.downcast::<u32>().expect("what the queue panicked with");
    self.reported.lock().unwrap().push(message);
    self.stop_and_send(At::Report);
    if self.log_panics.swap(false, Ordering::SeqCst) {
      resume_unwind(Box::new(LOG_PANIC));
    }
  }
}

impl MessageQueue for RealQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    let envelope = envelope.into_envelope();
    let given = number(&envelope);
    if self.refuses.swap(false, Ordering::SeqCst) {
      resume_unwind(Box::new(given));
    }
    self.queue.enqueue(envelope)?;
    self.holds.lock().unwrap().push(given);
    self.stop_and_send(At::HasPut);
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    let taken = self.queue.dequeue()?;
    self.holds.lock().unwrap().retain(|held| *held != number(&taken));
    Some(taken)
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.holds.lock().unwrap().clear();
    self.queue.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.queue.closes_on_drain()
  }
}

/// One walk: a top-level actor, from before its start.
struct World {
  // The guardian goes before the sender, which may wait for a lock that it holds.
  guardian: Option<(At, Stopping<Vec<u32>>)>,
  sender: Option<(u32, Steps)>,
  mailbox: Arc<Mailbox<Receiver>>,
  /// The run that keeps the scheduled bit, as messages are left.
  run: Option<MailboxRun<Receiver>>,
  /// The actor, once its mailbox has closed.
  closed: Option<Box<Seat<Receiver>>>,
  host: Host,
  start_locks: SectionLocks,
  run_asked_the_start: bool,
  real: Arc<RealQueue>,
  throws: Arc<AtomicBool>,
  dead: Dead,
  sent: u32,
}

impl World {
  fn new(host: Host) -> Self {
    let (start_locks, dead, throws) = (SectionLocks::default(), Dead::default(), Arc::<AtomicBool>::default());
    let real = Arc::new(RealQueue {
      queue: UnboundedQueue::new(&SpinLockFactory),
      holds: Mutex::default(),
      refuses: AtomicBool::new(false),
      reported: Mutex::default(),
      log_panics: AtomicBool::new(false),
      inside: Mutex::default(),
      mailbox: OnceLock::new(),
      dead: Arc::clone(&dead),
    });
    let build = {
      let (built, throws) = (Arc::clone(&real), Arc::clone(&throws));
      move || {
        if throws.load(Ordering::SeqCst) {
          resume_unwind(Box::new("the factory throws"));
        }
        Arc::clone(&built) as Arc<dyn MessageQueue>
      }
    };
    let unstarted = UnstartedQueue::new(Box::new(build), &start_locks);
    let unstarted = Arc::new(if host == Host::CanBlock { unstarted } else { unstarted.without_blocking_host() });
    let queue: Arc<dyn MessageQueue> = Arc::new(Arc::clone(&unstarted));
    let mailbox = Mailbox::new(Receiver::default(), queue, RunLimits::new(Throughput::new(1)));
    let mailbox = Arc::new(mailbox.with_unstarted_queue(unstarted).with_deferred_start(true));
    assert!(real.mailbox.set(Arc::downgrade(&mailbox)).is_ok(), "a queue has one mailbox");
    Self {
      guardian: None,
      sender: None,
      mailbox,
      run: None,
      closed: None,
      host,
      start_locks,
      run_asked_the_start: false,
      real,
      throws,
      dead,
      sent: 0,
    }
  }

  fn start(&self) -> &UnstartedQueue {
    self.mailbox.unstarted_queue().expect("a top-level actor")
  }

  /// On a host that can block, only the guardian itself gets a message in during
  /// the move, from inside the queue or the log handler of the user.
  fn send(&mut self) -> Result {
    self.sent += 1;
    match &self.guardian {
      | Some((at, guardian)) if self.host == Host::CanBlock => {
        *self.real.inside.lock().unwrap() = Some(self.sent);
        match guardian.goes_on()? {
          | Some(back) if back == *at => Ok(()),
          | other => Err(mismatch(format!("the guardian is at {other:?} after its own send")).into()),
        }
      },
      | _ => {
        send_to(&self.mailbox, self.sent, &self.dead);
        Ok(())
      },
    }
  }

  fn begin_send(&mut self) {
    self.sent += 1;
    let (mailbox, message, dead) = (Arc::clone(&self.mailbox), self.sent, Arc::clone(&self.dead));
    self.sender = Some((message, step_by_step(move || send_to(&mailbox, message, &dead))));
  }

  fn end_send(&mut self) -> Result {
    let (_, steps) = self.sender.take().ok_or_else(|| mismatch("nobody is on the way".into()))?;
    steps.finish();
    Ok(())
  }

  fn begin(&mut self, throws: bool) -> Result {
    self.throws.store(throws, Ordering::SeqCst);
    let (mailbox, real) = (Arc::clone(&self.mailbox), Arc::clone(&self.real));
    self.follow(Stopping::start(&[At::HasPut, At::Report], move || {
      let mut refused = Vec::new();
      let moved = catch_unwind(AssertUnwindSafe(|| {
        let refuse = |envelope: Refused| refused.push(number(&envelope.into_one()));
        drop(mailbox.build_unstarted_queue(&ActorRef::ignore(), refuse, |thrown| real.report(thrown)));
      }));
      if let Err(thrown) = moved {
        assert_eq!(thrown.downcast_ref(), Some(&LOG_PANIC), "only a log handler ends the move");
      }
      mailbox.point();
      refused
    }))
  }

  fn move_on(&mut self) -> Result {
    let (_, guardian) = self.guardian.take().ok_or_else(|| mismatch("the guardian does not move".into()))?;
    guardian.resume()?;
    self.follow(guardian)
  }

  /// Waits until the guardian has put one more message on the real queue, reports
  /// that it could not, or has started the actor.
  fn follow(&mut self, guardian: Stopping<Vec<u32>>) -> Result {
    if let Some(at) = guardian.next_stop()? {
      self.guardian = Some((at, guardian));
    } else {
      self.dead.lock().unwrap().extend(guardian.ends()?);
    }
    Ok(())
  }

  fn run_once(&mut self) -> Result {
    let before = self.start_locks.count();
    let run = self.run.take().or_else(|| Mailbox::try_schedule(&self.mailbox));
    let run = run.ok_or_else(|| mismatch("the mailbox has nothing to run".into()))?;
    if let RunOutcome::Again(run) = run.run(&mut (), None).outcome {
      self.run = Some(run);
    }
    self.run_asked_the_start = self.start_locks.count() > before;
    Ok(())
  }

  fn close(&mut self) {
    let drained = self.mailbox.close();
    self.dead.lock().unwrap().extend(drained.messages.iter().map(number));
    self.closed = drained.cell;
    self.run = None;
  }

  fn apply(&mut self, action: &str) -> Result {
    self.run_asked_the_start = false;
    match action {
      | "send" | "mutantSendOvertakes" => self.send()?,
      | "beginSend" => self.begin_send(),
      | "endSend" | "mutantEndSendKeepsBlindly" => self.end_send()?,
      | "sendSystem" => {
        let sent = self.mailbox.system_enqueue(SystemMessage::Suspend);
        sent.map_err(|_| mismatch("an open mailbox takes system messages".into()))?;
      },
      | "begin" => self.begin(false)?,
      | "beginThrowing" => self.begin(true)?,
      | "beginFailing" => {
        self.real.refuses.store(true, Ordering::SeqCst);
        self.begin(false)?;
      },
      | "moveOn" | "mutantMoveOnTakesOverEarly" | "mutantMoveOnLooksAtTheStart" => self.move_on()?,
      | "moveOnFailing" | "mutantMoveOnFailingEndsTheStart" => {
        self.real.refuses.store(true, Ordering::SeqCst);
        self.move_on()?;
      },
      | "reportThrows" | "mutantReportThrowsBehindTheMove" => {
        self.real.log_panics.store(true, Ordering::SeqCst);
        self.move_on()?;
      },
      | "runOnce" => self.run_once()?,
      | "close" => self.close(),
      | other => return Err(mismatch(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  /// Asks for the messages in each way that the kernel does.
  fn look(&self) -> Look {
    let before = self.start_locks.count();
    let waiting = self.mailbox.number_of_messages();
    let found = [self.mailbox.has_messages(), self.mailbox.queue.has_own_messages()];
    assert_eq!(found, [waiting > 0; 2], "{waiting} messages wait");
    Look { waiting, asks_the_start: self.run_asked_the_start || self.start_locks.count() > before }
  }

  fn seen(&self) -> Seen {
    let (start, has_failed) = (self.start(), self.start().has_failed());
    let look = self.look();
    let held = self.real.holds.lock().unwrap().clone();
    let handled = |receiver: &Receiver| receiver.handled.clone();
    Seen {
      turn: match (start.has_real(), &self.guardian) {
        | (false, _) => Turn::Waiting,
        | (true, Some((At::Report, _))) => Turn::Reporting,
        | (true, Some(_)) => Turn::Moving,
        | (true, None) => Turn::Ended,
      },
      factory: match (start.has_real(), has_failed) {
        | (false, _) => Factory::NotCalled,
        | (true, false) => Factory::Built,
        | (true, true) => Factory::Threw,
      },
      settled: start.is_settled(),
      closed: self.mailbox.is_closed(),
      real: if has_failed { vec![0; look.waiting] } else { held },
      system: self.mailbox.queued_system_messages().len(),
      sender: self.sender.as_ref().map_or(Sender::Nobody, |(message, _)| Sender::AtTheLock(*message)),
      handled: self
        .closed
        .as_deref()
        .map(|seat| handled(seat))
        .or_else(|| self.mailbox.with_cell(handled))
        .unwrap_or_default(),
      dead: self.dead.lock().unwrap().clone(),
      reports: self.real.reported.lock().unwrap().len(),
      look,
    }
  }
}

/// Where a walk first left the mailbox, and what both have there.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  model: String,
  mailbox: String,
}

/// The walks of one replay. Each has a mailbox of its own, up to its first
/// divergence.
#[derive(Default)]
struct Walks {
  world: Option<World>,
  started: usize,
  step: usize,
  action: String,
  actions: BTreeSet<String>,
  /// The hosts on which a sender on its way came to the real queue after all.
  came_late: BTreeSet<Host>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> Result {
    self.action = step.action_taken().to_string();
    self.actions.insert(self.action.clone());
    if self.action == "start" {
      self.started += 1;
      self.step = 0;
      let mut world = World::new(pick_value(step, "host")?);
      for _ in 0..pick_i64(step, "sent")? {
        world.send()?;
      }
      self.world = Some(world);
      return Ok(());
    }
    self.step += 1;
    let Some(world) = &mut self.world else { return Ok(()) };
    world.apply(&self.action)?;
    if self.action == "endSend" && world.start().is_settled() && !world.mailbox.is_closed() {
      self.came_late.insert(world.host);
    }
    Ok(())
  }

  fn compare(&mut self, model: &Seen) {
    let Some(mailbox) = self.world.as_ref().map(World::seen) else { return };
    let differing = model.fields().into_iter().zip(mailbox.fields()).find(|(model, mailbox)| model != mailbox);
    if let Some(((field, model), (_, mailbox))) = differing {
      self.world = None;
      let action = mem::take(&mut self.action);
      self.divergences.push(Divergence { step: self.step, action, field, model, mailbox });
    }
  }
}

/// A state of the model, or the walks that compare themselves with it.
#[derive(Deserialize)]
#[serde(from = "Vars")]
enum Compared {
  Model(Box<Seen>),
  Walks(Rc<RefCell<Walks>>),
}

#[derive(Deserialize)]
struct Vars {
  state: Seen,
}

impl From<Vars> for Compared {
  fn from(Vars { state }: Vars) -> Self {
    Self::Model(Box::new(state))
  }
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(seen) => seen.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl PartialEq for Compared {
  /// Notes a divergence, and lets the replay go on with the next walk.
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

struct TakeoverDriver(Rc<RefCell<Walks>>);

impl State<TakeoverDriver> for Compared {
  fn from_driver(driver: &TakeoverDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for TakeoverDriver {
  type State = Compared;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TakeoverDriver {
  type State = Compared;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let driver = TakeoverDriver(Rc::clone(&walks));
  let config = Config {
    test_name: format!("unstarted_queue_takeover {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      init: Some("start".into()),
      step: Some(step.into()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.into(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, samples, "{step}: every walk is replayed");
  walks
}

fn matches_the_model(mode: ReplayMode) {
  let walks = replay("step", WALKS, mode);
  assert!(walks.divergences.is_empty(), "the mailbox left the model: {:#?}", walks.divergences);
  let actions = [
    "begin",
    "beginFailing",
    "beginSend",
    "beginThrowing",
    "close",
    "endSend",
    "moveOn",
    "moveOnFailing",
    "reportThrows",
    "runOnce",
    "send",
    "sendSystem",
    "start",
  ];
  assert_eq!(walks.actions.into_iter().collect::<Vec<_>>(), actions);
  assert_eq!(walks.came_late.into_iter().collect::<Vec<_>>(), [Host::CanBlock, Host::CannotBlock]);
}

/// A walk leaves the mailbox at the broken action, and nowhere else.
fn rejects_each_mutant(mode: ReplayMode) {
  let (asks, asks_nobody) = ("Look { waiting: 2, asks_the_start: true }", "Look { waiting: 2, asks_the_start: false }");
  for (walk, action, field, step, model, mailbox) in [
    ("mutantStepKeepsBlindly", "mutantEndSendKeepsBlindly", "real", 4, "[1]", "[1, 2]"),
    ("mutantStepOvertakes", "mutantSendOvertakes", "real", 2, "[1, 3]", "[1]"),
    ("mutantStepTakesOverEarly", "mutantMoveOnTakesOverEarly", "turn", 2, "Ended", "Moving"),
    ("mutantStepLooksAtTheStart", "mutantMoveOnLooksAtTheStart", "look", 3, asks, asks_nobody),
    ("mutantStepFailureEndsTheStart", "mutantMoveOnFailingEndsTheStart", "turn", 2, "Ended", "Reporting"),
    ("mutantStepReportsBehindTheMove", "mutantReportThrowsBehindTheMove", "real", 3, "[2, 3]", "[]"),
  ] {
    let divergences = replay(walk, BROKEN_WALKS, mode).divergences;
    let places: BTreeSet<_> = divergences.iter().map(|it| (it.action.as_str(), it.field)).collect();
    assert_eq!(places, BTreeSet::from([(action, field)]), "{walk}: the action and the field of {divergences:#?}");
    let earliest = divergences.iter().map(|it| (it.step, it.model.as_str(), it.mailbox.as_str())).min();
    assert_eq!(earliest, Some((step, model, mailbox)), "{walk}: the step, and `{field}` of the model and the mailbox");
  }
}

#[test]
fn unstarted_queue_takeover_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn unstarted_queue_takeover_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_takeover_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_takeover_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
