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

//! Model-based tests that replay `specs/unstarted_queue.qnt` traces against
//! the real mailbox of an attached actor via `quint-connect` (#95, #2528).
//!
//! The guardian's turn is one call of the real
//! `Mailbox::build_unstarted_queue` on a thread of its own. The thread stops
//! where it is about to enter the mailbox's gate, where the real queue
//! classifies a message, and where the real queue is about to take one, until
//! the trace lets it go on. The close is the real `Mailbox::close` on another
//! thread, which stops where the queue is drained. So the trace puts a send, a
//! step of the close or a step of the move between any two others.
//!
//! Where the guardian puts a message on the real queue, and where the close
//! drains, the queue sends a system message to its own mailbox. It stays silent
//! at the end of the move, which still calls it inside the gate (#2439).
//!
//! The queue that the guardian builds is the default one, which notes what it
//! holds in the order it was given. After each step the driver compares that,
//! what the mailbox has kept, what the guardian has in hand, what waits behind
//! the move, what was handled, drained and refused, how far the guardian and
//! the close are, whether sends go straight to the real queue, whether that
//! queue is closed, and what the mailbox answered its queue with the model.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::vec::Vec;
use core::cell::Cell;
use core::mem;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::env;
use std::sync::Mutex;
use std::thread;
use std::thread_local;

use fraktor_actor_port::sync::{LockFactory, RawLock};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::queue_stops_test::{mismatch, stop, Answer, At, CallingQueue, Stopping, WayBack};
use super::{envelope, number, Keeper, Mailbox};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue};
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_i64,
  rejected_as_named, run_mbt, TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/unstarted_queue.qnt";
const SEED: &str = "0x95";
const SAMPLES: usize = 3_000;
const STEPS: usize = 14;
// A guardian that never came to the gate would keep this thread waiting.
const DEADLINE: Duration = Duration::from_secs(300);

// The model's stages of a message.
const QUEUED: i64 = 1;
const IN_HAND: i64 = 2;
const BEHIND_THE_MOVE: i64 = 3;
const HANDLED: i64 = 4;
const DRAINED: i64 = 5;
const REFUSED: i64 = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Guardian {
  Waiting,
  Moving,
  Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closer {
  Open,
  Closing,
  Closed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MoveState {
  queued: Vec<i64>,
  in_hand: Vec<i64>,
  behind: Vec<i64>,
  handled: Vec<i64>,
  drained: Vec<i64>,
  refused: BTreeSet<i64>,
  guardian: Guardian,
  // Whether the guardian is about to put a message on the real queue.
  admitted: bool,
  settled: bool,
  closer: Closer,
  closed: bool,
  answer: Answer,
  // Whether the real queue is closed, once it takes the sends.
  real_closed: Option<bool>,
}

impl<'de> Deserialize<'de> for MoveState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct SpecMessage {
      stage: i64,
      place: i64,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spec {
      m1: SpecMessage,
      m2: SpecMessage,
      m3: SpecMessage,
      guardian: i64,
      admitted: bool,
      settled: bool,
      closer: i64,
      queue_closed: bool,
      answer: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let messages = [(1, spec.m1), (2, spec.m2), (3, spec.m3)];
    let in_places = |stage| -> Vec<i64> {
      let there = messages.iter().filter(|(_, message)| message.stage == stage);
      there.map(|(number, message)| (message.place, *number)).collect::<BTreeMap<_, _>>().into_values().collect()
    };
    let guardian = match spec.guardian {
      | 0 => Guardian::Waiting,
      | 1 => Guardian::Moving,
      | 2 => Guardian::Done,
      | other => panic!("unexpected phase {other} of the guardian"),
    };
    let closer = match spec.closer {
      | 0 => Closer::Open,
      | 1 => Closer::Closing,
      | 2 => Closer::Closed,
      | other => panic!("unexpected phase {other} of the close"),
    };
    Ok(Self {
      queued: in_places(QUEUED),
      in_hand: in_places(IN_HAND),
      behind: in_places(BEHIND_THE_MOVE),
      handled: in_places(HANDLED),
      drained: in_places(DRAINED),
      refused: messages.iter().filter(|(_, message)| message.stage == REFUSED).map(|(number, _)| *number).collect(),
      guardian,
      admitted: spec.admitted,
      settled: spec.settled,
      closer,
      closed: closer != Closer::Open,
      answer: Answer::of_the_model(spec.answer),
      real_closed: (guardian != Guardian::Waiting).then_some(spec.queue_closed),
    })
  }
}

thread_local! {
  // Whether this thread is inside the gate.
  static IN_THE_GATE: Cell<bool> = const { Cell::new(false) };
}

/// The gate of the mailbox, which stops the guardian before it enters.
struct StoppingGate(Box<dyn RawLock>);

fn inside(section: &mut dyn FnMut()) {
  IN_THE_GATE.set(true);
  section();
  IN_THE_GATE.set(false);
}

// SAFETY: every section runs under the lock inside, which keeps the contract.
unsafe impl RawLock for StoppingGate {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(&mut || inside(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    stop(At::Gate);
    self.0.try_lock(&mut || inside(section))
  }
}

struct StoppingGates;

impl LockFactory for StoppingGates {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StoppingGate(SpinLockFactory.new_lock()))
  }
}

/// The default queue, which notes what it holds in the order it was given.
struct NotedQueue {
  queue: UnboundedQueue,
  holds: Mutex<Vec<i64>>,
  way_back: Arc<WayBack>,
}

impl NotedQueue {
  fn holds(&self) -> Vec<i64> {
    self.holds.lock().unwrap().clone()
  }
}

impl MessageQueue for NotedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    stop(At::Classify);
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    if !IN_THE_GATE.get() {
      self.way_back.call_back(At::Put);
    }
    let envelope = envelope.into_envelope();
    let given = i64::from(number(&envelope));
    self.queue.enqueue(envelope)?;
    self.holds.lock().unwrap().push(given);
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    let taken = self.queue.dequeue()?;
    self.holds.lock().unwrap().retain(|held| *held != i64::from(number(&taken)));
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

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  sent_during_the_move: AtomicUsize,
  closed_during_the_move: AtomicUsize,
  handed_back: AtomicUsize,
  closed_before_the_move: AtomicUsize,
  put_while_closing: AtomicUsize,
  ended_while_closing: AtomicUsize,
}

struct MoveDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  real: Arc<NotedQueue>,
  way_back: Arc<WayBack>,
  // The guardian's turn, which ends with what it hands to dead letters.
  turn: Option<Stopping<Vec<i64>>>,
  // Where the guardian has stopped.
  at: Option<At>,
  closing: Option<Stopping<Vec<Envelope>>>,
  closer: Closer,
  kept: Vec<i64>,
  in_hand: Vec<i64>,
  behind: Vec<i64>,
  handled: Vec<i64>,
  drained: Vec<i64>,
  refused: BTreeSet<i64>,
  // What the real queue did not get from the guardian.
  handed_back: Vec<i64>,
}

impl Default for MoveDriver {
  fn default() -> Self {
    let way_back = Arc::<WayBack>::default();
    let real = Arc::new(NotedQueue {
      queue: UnboundedQueue::new(&SpinLockFactory),
      holds: Mutex::default(),
      way_back: Arc::clone(&way_back),
    });
    let built: Arc<dyn MessageQueue> = Arc::clone(&real) as _;
    let unstarted = Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&built))));
    let queue: Arc<dyn MessageQueue> = Arc::new(Arc::clone(&unstarted));
    let queue = Arc::new(CallingQueue { way_back: Arc::clone(&way_back), ..CallingQueue::new(queue) });
    let limits = RunLimits::new(Throughput::new(5));
    let refused = Mailbox::<Keeper>::recording_refused_route();
    let mailbox = Mailbox::for_actor(queue, limits, &StoppingGates, Weak::new(), refused);
    let mailbox = Arc::new(mailbox.with_unstarted_queue(unstarted).with_deferred_start(true));
    way_back.lead_to(&mailbox);
    Self {
      reached: Arc::default(),
      mailbox,
      real,
      way_back,
      turn: None,
      at: None,
      closing: None,
      closer: Closer::Open,
      kept: Vec::new(),
      in_hand: Vec::new(),
      behind: Vec::new(),
      handled: Vec::new(),
      drained: Vec::new(),
      refused: BTreeSet::new(),
      handed_back: Vec::new(),
    }
  }
}

impl MoveDriver {
  fn guardian(&self) -> Guardian {
    let unstarted = self.mailbox.unstarted_queue().expect("an attached actor");
    match (unstarted.has_real(), &self.turn) {
      | (false, _) => Guardian::Waiting,
      | (true, Some(_)) => Guardian::Moving,
      | (true, None) => Guardian::Done,
    }
  }

  fn is_settled(&self) -> bool {
    self.mailbox.unstarted_queue().expect("an attached actor").is_settled()
  }

  fn send(&mut self, message: i64) -> Result {
    if let Err(refused) = self.mailbox.enqueue(envelope(u32::try_from(message)?)) {
      if i64::from(number(&refused)) != message {
        return Err(mismatch(format!("the sender of {message} got {} back", number(&refused))).into());
      }
      self.refused.insert(message);
    } else if self.guardian() == Guardian::Waiting {
      self.kept.push(message);
    } else if !self.real.holds().contains(&message) {
      self.reached.sent_during_the_move.fetch_add(1, Ordering::Relaxed);
      self.behind.push(message);
    }
    Ok(())
  }

  /// Lets the guardian go on from `at` to its next stop.
  fn guardian_goes_on_from(&mut self, at: At) -> Result {
    if self.at != Some(at) {
      return Err(mismatch(format!("the guardian is at {:?}, not at {at:?}", self.at)).into());
    }
    let turn = self.turn.as_ref().ok_or_else(|| mismatch("the guardian has not begun".into()))?;
    self.at = turn.goes_on()?;
    Ok(())
  }

  fn begin_move(&mut self) -> Result {
    if self.closer == Closer::Closed {
      self.reached.closed_before_the_move.fetch_add(1, Ordering::Relaxed);
    }
    let mailbox = Arc::clone(&self.mailbox);
    let turn = Stopping::start(&[At::Gate, At::Classify, At::Put], move || {
      let mut refused = Vec::new();
      let thrown = mailbox.build_unstarted_queue(
        |envelope| refused.push(i64::from(number(&envelope))),
        || panic!("no executor refuses a run"),
      );
      assert!(thrown.is_none(), "the factory does not throw");
      refused
    });
    self.at = turn.next_stop()?;
    self.turn = Some(turn);
    self.guardian_goes_on_from(At::Gate)?;
    self.in_hand = mem::take(&mut self.kept);
    Ok(())
  }

  /// The guardian takes the next message in hand to the admissions, which let
  /// it on to the real queue or hand it back.
  fn admit(&mut self) -> Result {
    self.guardian_goes_on_from(At::Classify)?;
    if self.at != Some(At::Put) {
      let handed_back = self.in_hand.remove(0);
      self.refused.insert(handed_back);
      self.handed_back.push(handed_back);
    }
    Ok(())
  }

  fn put(&mut self) -> Result {
    if self.closer == Closer::Closing {
      self.reached.put_while_closing.fetch_add(1, Ordering::Relaxed);
    }
    self.guardian_goes_on_from(At::Put)?;
    let put = self.in_hand.remove(0);
    if !self.real.holds().contains(&put) {
      return Err(mismatch(format!("the real queue did not take {put}")).into());
    }
    Ok(())
  }

  fn end_move(&mut self) -> Result {
    self.guardian_goes_on_from(At::Gate)?;
    let turn = self.turn.take().ok_or_else(|| mismatch("the guardian has not begun".into()))?;
    if let Some(at) = self.at {
      return Err(mismatch(format!("the move goes on, at {at:?}")).into());
    }
    let handed_back = turn.ends()?;
    if handed_back != self.handed_back {
      let expected = &self.handed_back;
      return Err(mismatch(format!("the guardian handed {handed_back:?} to dead letters, not {expected:?}")).into());
    }
    self.reached.handed_back.fetch_add(handed_back.len(), Ordering::Relaxed);
    if self.closer == Closer::Closing {
      self.reached.ended_while_closing.fetch_add(self.behind.len(), Ordering::Relaxed);
    }
    let holds = self.real.holds();
    self.behind.retain(|message| !holds.contains(message));
    Ok(())
  }

  /// Starts the close, and returns once it has left the gate.
  fn close(&mut self) {
    if self.guardian() == Guardian::Moving {
      self.reached.closed_during_the_move.fetch_add(1, Ordering::Relaxed);
    }
    let mailbox = Arc::clone(&self.mailbox);
    self.closing = Some(Stopping::start(&[At::Drain], move || mailbox.close().messages));
    while !self.mailbox.admissions.is_sealed() {
      thread::yield_now();
    }
    self.mailbox.gate.with(|_| {});
    self.closer = Closer::Closing;
  }

  fn drain(&mut self) -> Result {
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    self.drained = closing.ends_from(At::Drain)?.iter().map(|envelope| i64::from(number(envelope))).collect();
    self.kept.retain(|message| !self.drained.contains(message));
    self.behind.retain(|message| !self.drained.contains(message));
    self.closer = Closer::Closed;
    Ok(())
  }
}

impl State<MoveDriver> for MoveState {
  fn from_driver(driver: &MoveDriver) -> Result<Self> {
    let guardian = driver.guardian();
    let queued = if guardian == Guardian::Waiting { driver.kept.clone() } else { driver.real.holds() };
    let counted = driver.mailbox.number_of_messages();
    if counted != queued.len() + driver.behind.len() {
      return Err(mismatch(format!("the mailbox counts {counted}, not {queued:?} and {:?}", driver.behind)).into());
    }
    let admitted = driver.at == Some(At::Put);
    if admitted && driver.closing.as_ref().is_some_and(|closing| closing.has_stopped().is_some()) {
      return Err(mismatch("the close drains while a message is on its way to the queue".into()).into());
    }
    Ok(Self {
      queued,
      in_hand: driver.in_hand.clone(),
      behind: driver.behind.clone(),
      handled: driver.handled.clone(),
      drained: driver.drained.clone(),
      refused: driver.refused.clone(),
      guardian,
      admitted,
      settled: driver.is_settled(),
      closer: driver.closer,
      closed: driver.mailbox.is_closed(),
      answer: driver.way_back.answer(),
      real_closed: (guardian != Guardian::Waiting).then(|| driver.real.queue.is_closed()),
    })
  }
}

impl Driver for MoveDriver {
  type State = MoveState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "Send" => self.send(pick_i64(step, "m")?)?,
      | "BeginMove" => self.begin_move()?,
      | "Admit" => self.admit()?,
      | "Put" => self.put()?,
      | "EndMove" => self.end_move()?,
      | "Close" => self.close(),
      | "Drain" => self.drain()?,
      | "Take" => {
        let taken = self.mailbox.queue.dequeue().ok_or_else(|| mismatch("the real queue is empty".into()))?;
        self.handled.push(i64::from(number(&taken)));
      },
      | other => return Err(mismatch(format!("unexpected action `{other}` of the unstarted queue")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of unstarted_queue", || {
    for run in [
      "aSendDuringTheMoveWaitsBehindItTest",
      "aCloseDuringTheMoveTakesWhatWaitsTest",
      "aMoveThatEndsDuringTheCloseTest",
      "aSendAfterACloseDuringTheMoveIsRefusedTest",
      "aCloseWaitsForAnAdmittedMessageTest",
      "aCloseBeforeTheMoveLeavesNothingTest",
      "aMoveThatBeginsDuringTheCloseTest",
    ] {
      run_test(MoveDriver::default(), named_mbt_config(SPEC, run, SEED)).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    }
    let driver = MoveDriver::default();
    let reached = Arc::clone(&driver.reached);
    run_mbt("unstarted_queue_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(reached.sent_during_the_move.load(Ordering::Relaxed) > 0, "no trace sent during the move");
      assert!(reached.closed_during_the_move.load(Ordering::Relaxed) > 0, "no trace closed during the move");
      assert!(reached.handed_back.load(Ordering::Relaxed) > 0, "no guardian found the mailbox closed at an offer");
      assert!(reached.closed_before_the_move.load(Ordering::Relaxed) > 0, "no trace closed before the move");
      let called_back = reached.put_while_closing.load(Ordering::Relaxed);
      assert!(called_back > 0, "no queue called its mailbox back while the close waited for the guardian");
      let left = reached.ended_while_closing.load(Ordering::Relaxed);
      assert!(left > 0, "no move ended during a close with a message behind it");
    }
  });
}

type Mutant = TraceMutant<'static, MoveState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// mailbox must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_mbt_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of unstarted_queue", || {
    let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
    let controls = [
      (
        mutant("overtakeTheMoveTest", "pure val replayMode = OvertakeTheMove", |model, rust| {
          rust.guardian == Guardian::Moving && model.behind.is_empty() && model.queued.ends_with(&rust.behind)
        }),
        "Send",
      ),
      (
        mutant("forgetWhatWaitsTest", "pure val replayMode = ForgetWhatWaits", |model, rust| {
          rust.guardian == Guardian::Done && !model.behind.is_empty() && rust.queued.ends_with(&model.behind)
        }),
        "EndMove",
      ),
      (
        mutant("settleOnceClosedTest", "pure val replayMode = SettleOnceClosed", |model, rust| {
          rust.closed && (model.settled, rust.settled) == (true, false)
        }),
        "EndMove",
      ),
      (
        mutant("putInsideTheGateTest", "pure val replayMode = PutInsideTheGate", |model, rust| {
          model.answer == Answer::Never && matches!(rust.answer, Answer::Taken | Answer::TurnedAway)
        }),
        "Put",
      ),
    ];
    assert_all_rejected(controls.iter().map(|(control, at)| {
      rejected_as_named(control.name, MoveDriver::default(), Some(*at), control.differs, |driver| {
        run_test(driver, named_mbt_config(SPEC, control.name, SEED))
      })
    }));
    assert_rejects_mutants_at_with_start(
      "unstarted_queue",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken == "Init",
      MoveDriver::default,
    );
  });
}
