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

//! Model-based tests that replay `specs/impl/unstarted_queue_impl.qnt` traces against
//! the real mailbox of an attached actor via `quint-connect` (#95, #2528, #2439).
//!
//! The guardian's turn is one call of the real `Mailbox::build_unstarted_queue`
//! on a thread of its own. On the blocking test host, `UnstartedQueue` holds
//! its re-entrant `move_lock` across the move (matching Pekko's
//! `UnstartedCell.lock`, `RepointableActorRef.scala:214,224-250,267-290`).
//! Inside the real queue's `enqueue_classified`, the guardian pauses before
//! (`At::Put`) and after putting each message, where the custom queue may send
//! both system messages (`WayBack`) and re-entrant normal messages
//! (`ReentrantSend`) to its own mailbox. External senders arriving during the
//! move (`StartExternalSend`) run on another thread and wait on `move_lock`
//! until the move finishes, also when the mailbox has closed meanwhile (#4086).
//! No replayed sender may wait out the push timeout. The close runs
//! `Mailbox::close` on another thread, never waiting on `move_lock`.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::vec::Vec;
use core::mem;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::env;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Mutex, OnceLock};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::queue_stops_test::{mismatch, stop, Answer, At, CallingQueue, Stopping, WayBack};
use super::{envelope, number, Keeper, Mailbox};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::UnstartedPushTimeout;
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue};
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_i64,
  rejected_as_named, run_mbt, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/unstarted_queue_impl.qnt";
const SEED: &str = "0x95";
const SAMPLES: usize = 3_000;
const STEPS: usize = 16;
// A deadlock on `move_lock` or `drain` would hang without this bound.
const DEADLINE: Duration = Duration::from_secs(300);

// The model's stages of a message.
const IN_BUFFER: i64 = 1;
const IN_HAND: i64 = 2;
const WAITING_FOR_LOCK: i64 = 3;
const QUEUED: i64 = 4;
const HANDLED: i64 = 5;
const DRAINED: i64 = 6;
const REFUSED: i64 = 7;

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
  in_buffer: Vec<i64>,
  in_hand: Vec<i64>,
  waiting: Option<i64>,
  queued: Vec<i64>,
  handled: Vec<i64>,
  drained: Vec<i64>,
  refused: BTreeSet<i64>,
  guardian: Guardian,
  at_put: bool,
  settled: bool,
  closer: Closer,
  closed: bool,
  answer: Answer,
  // Whether the real queue is closed, once it has been built.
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
      at_put: bool,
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
    let waiting = in_places(WAITING_FOR_LOCK).into_iter().next();
    Ok(Self {
      in_buffer: in_places(IN_BUFFER),
      in_hand: in_places(IN_HAND),
      waiting,
      queued: in_places(QUEUED),
      handled: in_places(HANDLED),
      drained: in_places(DRAINED),
      refused: messages.iter().filter(|(_, message)| message.stage == REFUSED).map(|(number, _)| *number).collect(),
      guardian,
      at_put: spec.at_put,
      settled: spec.settled,
      closer,
      closed: closer != Closer::Open,
      answer: Answer::of_the_model(spec.answer),
      real_closed: (guardian != Guardian::Waiting).then_some(spec.queue_closed),
    })
  }
}

/// Command sent to the guardian thread while paused inside the custom queue
/// right after putting a message.
enum AfterPut {
  ReentrantSend(i64),
  Continue,
}

struct AfterPutGate {
  arrived: mpsc::Sender<()>,
  commands: Mutex<mpsc::Receiver<AfterPut>>,
  results: mpsc::Sender<result::Result<(), Refused>>,
  mailbox: OnceLock<Weak<Mailbox<Keeper>>>,
}

impl AfterPutGate {
  fn wait_for_continue(&self) {
    if self.arrived.send(()).is_err() {
      return;
    }
    loop {
      let command = {
        let rx = self.commands.lock().unwrap();
        rx.recv()
      };
      match command {
        | Ok(AfterPut::ReentrantSend(message)) => {
          let mailbox = self.mailbox.get().and_then(Weak::upgrade).expect("the mailbox of the queue");
          let outcome =
            WayBack::without_stops(|| mailbox.enqueue(envelope(u32::try_from(message).expect("small message id"))));
          if self.results.send(outcome).is_err() {
            return;
          }
        },
        | Ok(AfterPut::Continue) | Err(_) => return,
      }
    }
  }
}

/// The default queue, which notes what it holds in the order it was given and
/// pauses the moving guardian thread inside `enqueue_classified`.
struct NotedQueue {
  queue: UnboundedQueue,
  holds: Mutex<Vec<i64>>,
  way_back: Arc<WayBack>,
  after_put: Arc<AfterPutGate>,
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
    let is_mover = self.way_back.call_back(At::Put);
    let envelope = envelope.into_envelope();
    let given = i64::from(number(&envelope));
    let outcome = self.queue.enqueue(envelope);
    if outcome.is_ok() {
      self.holds.lock().unwrap().push(given);
    }
    if is_mover {
      self.after_put.wait_for_continue();
    }
    outcome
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
  external_waited: AtomicUsize,
  external_waited_once_closed: AtomicUsize,
  reentrant_sent: AtomicUsize,
  reentrant_refused_once_closed: AtomicUsize,
  closed_during_the_move: AtomicUsize,
  drained_during_the_move: AtomicUsize,
  handed_back: AtomicUsize,
  closed_before_the_move: AtomicUsize,
  put_while_closing: AtomicUsize,
}

struct MoveDriver {
  // Drop `commands` and `turn` BEFORE `external` so `move_lock` is released
  // before any blocked external sender thread is joined.
  commands: Option<mpsc::Sender<AfterPut>>,
  turn: Option<Stopping<Vec<i64>>>,
  external: Option<(i64, Stopping<result::Result<(), Refused>>)>,
  closing: Option<Stopping<Vec<Envelope>>>,
  arrived: mpsc::Receiver<()>,
  reentrant_results: mpsc::Receiver<result::Result<(), Refused>>,
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  real: Arc<NotedQueue>,
  way_back: Arc<WayBack>,
  closer: Closer,
  in_buffer: Vec<i64>,
  in_hand: Vec<i64>,
  handled: Vec<i64>,
  drained: Vec<i64>,
  refused: BTreeSet<i64>,
  handed_back: Vec<i64>,
  at_put: bool,
}

impl Default for MoveDriver {
  fn default() -> Self {
    let (arrived_tx, arrived) = mpsc::channel();
    let (commands_tx, commands_rx) = mpsc::channel();
    let (results_tx, reentrant_results) = mpsc::channel();
    let after_put = Arc::new(AfterPutGate {
      arrived: arrived_tx,
      commands: Mutex::new(commands_rx),
      results: results_tx,
      mailbox: OnceLock::new(),
    });
    let way_back = Arc::<WayBack>::default();
    let real = Arc::new(NotedQueue {
      queue: UnboundedQueue::new(&SpinLockFactory),
      holds: Mutex::default(),
      way_back: Arc::clone(&way_back),
      after_put: Arc::clone(&after_put),
    });
    let built: Arc<dyn MessageQueue> = Arc::clone(&real) as _;
    let unstarted = UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory);
    let unstarted = Arc::new(unstarted.with_push_timeout(dilated(UnstartedPushTimeout::defaults().duration())));
    let queue: Arc<dyn MessageQueue> = Arc::new(Arc::clone(&unstarted));
    let queue = Arc::new(CallingQueue { way_back: Arc::clone(&way_back), ..CallingQueue::new(queue) });
    let limits = RunLimits::new(Throughput::new(5));
    let refused = Mailbox::<Keeper>::recording_refused_route();
    let mailbox = Mailbox::for_actor(queue, limits, Weak::new(), refused);
    let mailbox = Arc::new(mailbox.with_unstarted_queue(unstarted).with_deferred_start(true));
    way_back.lead_to(&mailbox);
    assert!(after_put.mailbox.set(Arc::downgrade(&mailbox)).is_ok());
    Self {
      commands: Some(commands_tx),
      turn: None,
      external: None,
      closing: None,
      arrived,
      reentrant_results,
      reached: Arc::default(),
      mailbox,
      real,
      way_back,
      closer: Closer::Open,
      in_buffer: Vec::new(),
      in_hand: Vec::new(),
      handled: Vec::new(),
      drained: Vec::new(),
      refused: BTreeSet::new(),
      handed_back: Vec::new(),
      at_put: false,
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

  /// Notes that the closed mailbox handed `message` back to its sender. Any other refusal is a
  /// mismatch, above all one of a sender that waited out the push timeout.
  fn note_refused(&mut self, message: i64, refused: &Refused) -> Result {
    let why = match refused {
      | Refused::Closed(envelope) if i64::from(number(envelope)) == message => {
        self.refused.insert(message);
        return Ok(());
      },
      | Refused::Closed(envelope) => format!("got {} back", number(envelope)),
      | Refused::TimedOut(_) => "waited for `move_lock` until the push timeout ran out".into(),
      | Refused::Full(_) => "found the mailbox full".into(),
      | Refused::Late(_) => "got what came after the last drain".into(),
    };
    Err(mismatch(format!("the sender of {message} {why}")).into())
  }

  fn send(&mut self, message: i64) -> Result {
    match self.mailbox.enqueue(envelope(u32::try_from(message)?)) {
      | Err(refused) => self.note_refused(message, &refused)?,
      | Ok(()) => {
        if self.guardian() == Guardian::Waiting {
          self.in_buffer.push(message);
        }
      },
    }
    Ok(())
  }

  fn start_external_send(&mut self, message: i64) -> Result {
    if self.external.is_some() {
      return Err(mismatch("an external sender is already waiting".into()).into());
    }
    let mailbox = Arc::clone(&self.mailbox);
    let msg = u32::try_from(message)?;
    let sending = Stopping::start(&[At::Classify], move || mailbox.enqueue(envelope(msg)));
    if sending.next_stop()? != Some(At::Classify) {
      return Err(mismatch(format!("external sender of {message} did not reach classify")).into());
    }
    // Let the external sender proceed into `move_lock.enter_within(...)` and block.
    sending.resume()?;
    self.reached.external_waited.fetch_add(1, Ordering::Relaxed);
    if self.closer != Closer::Open {
      self.reached.external_waited_once_closed.fetch_add(1, Ordering::Relaxed);
    }
    self.external = Some((message, sending));
    Ok(())
  }

  /// The external sender that still waits on `move_lock`. One that has its answer does not.
  fn waiting(&self) -> Option<i64> {
    self.external.as_ref().filter(|(_, sending)| !sending.has_ended()).map(|(message, _)| *message)
  }

  /// Joins the external sender, which the end of the move has let into `move_lock`.
  fn end_external_send(&mut self) -> Result {
    let Some((message, sending)) = self.external.take() else { return Ok(()) };
    match sending.ends()? {
      | Ok(()) if self.real.holds().contains(&message) => Ok(()),
      | Ok(()) => Err(mismatch(format!("external waiter {message} returned Ok but is not on real")).into()),
      | Err(refused) => self.note_refused(message, &refused),
    }
  }

  fn reentrant_send(&mut self, message: i64) -> Result {
    let commands = self.commands.as_ref().ok_or_else(|| mismatch("the guardian gate is closed".into()))?;
    commands.send(AfterPut::ReentrantSend(message))?;
    let outcome = self
      .reentrant_results
      .recv_timeout(dilated(Duration::from_secs(5)))
      .map_err(|_| mismatch("re-entrant send did not return".into()))?;
    match outcome {
      | Ok(()) => {
        self.reached.reentrant_sent.fetch_add(1, Ordering::Relaxed);
        self.in_buffer.push(message);
      },
      | Err(refused) => {
        self.note_refused(message, &refused)?;
        self.reached.reentrant_refused_once_closed.fetch_add(1, Ordering::Relaxed);
      },
    }
    Ok(())
  }

  fn begin_move(&mut self) -> Result {
    if self.closer == Closer::Closed {
      self.reached.closed_before_the_move.fetch_add(1, Ordering::Relaxed);
    }
    let mailbox = Arc::clone(&self.mailbox);
    let turn = Stopping::start(&[At::Put], move || {
      let mut refused = Vec::new();
      let moved = mailbox.build_unstarted_queue(
        &ActorRef::ignore(),
        |envelope| refused.push(i64::from(number(&envelope.into_one()))),
        |_| {},
      );
      assert!(moved.creation_failure.is_none(), "the factory does not throw");
      refused
    });
    match turn.next_stop()? {
      | Some(At::Put) => {
        let first = self.in_buffer.remove(0);
        self.in_hand.push(first);
        self.at_put = true;
        self.turn = Some(turn);
      },
      | None => {
        let handed_back = turn.ends()?;
        let expected = if self.closer == Closer::Open { Vec::new() } else { mem::take(&mut self.in_buffer) };
        if handed_back != expected {
          return Err(
            mismatch(format!("guardian handed {handed_back:?} to dead letters, expected {expected:?}")).into(),
          );
        }
        self.reached.handed_back.fetch_add(handed_back.len(), Ordering::Relaxed);
        self.refused.extend(handed_back);
        self.at_put = false;
      },
      | Some(other) => return Err(mismatch(format!("guardian stopped unexpectedly at {other:?}")).into()),
    }
    Ok(())
  }

  fn put(&mut self) -> Result {
    if !self.at_put {
      return Err(mismatch("put called when guardian is not at At::Put".into()).into());
    }
    if self.closer != Closer::Open {
      self.reached.put_while_closing.fetch_add(1, Ordering::Relaxed);
    }
    let turn = self.turn.as_ref().ok_or_else(|| mismatch("the guardian has not begun".into()))?;
    turn.resume()?;
    match self.arrived.recv_timeout(dilated(Duration::from_secs(5))) {
      | Ok(()) => {},
      | Err(RecvTimeoutError::Timeout) => return Err(mismatch("guardian did not reach after-put pause".into()).into()),
      | Err(RecvTimeoutError::Disconnected) => {
        return Err(mismatch("guardian ended before after-put pause".into()).into())
      },
    }
    let put = self.in_hand.remove(0);
    if !self.real.holds().contains(&put) {
      self.refused.insert(put);
      self.handed_back.push(put);
    }
    self.at_put = false;
    Ok(())
  }

  fn advance_move(&mut self) -> Result {
    if self.at_put {
      return Err(mismatch("advance_move called while guardian is still at At::Put".into()).into());
    }
    if self.external.is_some() && self.waiting().is_none() {
      return Err(mismatch("the external sender did not wait for the end of the move".into()).into());
    }
    let commands = self.commands.as_ref().ok_or_else(|| mismatch("the guardian gate is closed".into()))?;
    commands.send(AfterPut::Continue)?;
    let turn = self.turn.take().ok_or_else(|| mismatch("the guardian has not begun".into()))?;
    match turn.next_stop()? {
      | Some(At::Put) => {
        let next = self.in_buffer.remove(0);
        self.in_hand.push(next);
        self.at_put = true;
        self.turn = Some(turn);
      },
      | None => {
        let handed_back = turn.ends()?;
        let mut expected = mem::take(&mut self.handed_back);
        if self.closer != Closer::Open {
          let remaining = mem::take(&mut self.in_buffer);
          self.refused.extend(remaining.iter().copied());
          expected.extend(remaining);
        }
        if handed_back != expected {
          return Err(
            mismatch(format!("guardian handed {handed_back:?} to dead letters, expected {expected:?}")).into(),
          );
        }
        self.reached.handed_back.fetch_add(handed_back.len(), Ordering::Relaxed);
        self.end_external_send()?;
      },
      | Some(other) => return Err(mismatch(format!("guardian stopped unexpectedly at {other:?}")).into()),
    }
    Ok(())
  }

  /// Starts `Mailbox::close` without waiting on `move_lock`, stopping right
  /// before `drain`.
  fn close(&mut self) -> Result {
    if self.guardian() == Guardian::Moving {
      self.reached.closed_during_the_move.fetch_add(1, Ordering::Relaxed);
    }
    let mailbox = Arc::clone(&self.mailbox);
    let closing = Stopping::start(&[At::Drain], move || mailbox.close().messages.into_iter().collect());
    if closing.next_stop()? != Some(At::Drain) {
      return Err(mismatch("the close did not reach drain".into()).into());
    }
    self.closing = Some(closing);
    self.closer = Closer::Closing;
    Ok(())
  }

  /// Runs `drain()` without waiting on `move_lock`.
  fn drain(&mut self) -> Result {
    if self.guardian() == Guardian::Moving {
      self.reached.drained_during_the_move.fetch_add(1, Ordering::Relaxed);
    }
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    if let Some(at) = closing.goes_on()? {
      return Err(mismatch(format!("the close stopped once more, at {at:?}")).into());
    }
    self.drained = closing.ends()?.iter().map(|envelope| i64::from(number(envelope))).collect();
    self.in_buffer.retain(|message| !self.drained.contains(message));
    self.closer = Closer::Closed;
    Ok(())
  }
}

impl State<MoveDriver> for MoveState {
  fn from_driver(driver: &MoveDriver) -> Result<Self> {
    let guardian = driver.guardian();
    let queued = if guardian == Guardian::Waiting { Vec::new() } else { driver.real.holds() };
    let counted = driver.mailbox.number_of_messages();
    if counted != queued.len() + driver.in_buffer.len() {
      return Err(
        mismatch(format!("the mailbox counts {counted}, not real {queued:?} and buffer {:?}", driver.in_buffer)).into(),
      );
    }
    Ok(Self {
      in_buffer: driver.in_buffer.clone(),
      in_hand: driver.in_hand.clone(),
      waiting: driver.waiting(),
      queued,
      handled: driver.handled.clone(),
      drained: driver.drained.clone(),
      refused: driver.refused.clone(),
      guardian,
      at_put: driver.at_put,
      settled: driver.is_settled(),
      closer: driver.closer,
      closed: driver.mailbox.is_closed(),
      answer: driver.way_back.answer(),
      real_closed: (guardian != Guardian::Waiting).then(|| driver.real.queue.is_closed()),
    })
  }
}

impl ReplayDriver for MoveDriver {
  type State = MoveState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "Send" => self.send(pick_i64(step, "m")?)?,
      | "StartExternalSend" => self.start_external_send(pick_i64(step, "m")?)?,
      | "ReentrantSend" => self.reentrant_send(pick_i64(step, "m")?)?,
      | "BeginMove" => self.begin_move()?,
      | "Put" => self.put()?,
      | "AdvanceMove" => self.advance_move()?,
      | "Close" => self.close()?,
      | "Drain" => self.drain()?,
      | "Take" => {
        let taken = self.mailbox.queue.dequeue(None).ok_or_else(|| mismatch("the real queue is empty".into()))?;
        self.handled.push(i64::from(number(&taken)));
      },
      | other => return Err(mismatch(format!("unexpected action `{other}` of the unstarted queue")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for MoveDriver {
  type State = MoveState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of unstarted_queue", || {
    for run in [
      "externalWaiterLandsBehindMovedAndReentrantTest",
      "aCloseDuringTheMoveDoesNotWaitTest",
      "aMoveThatEndsDuringTheCloseTest",
      "aSendAfterACloseDuringTheMoveIsRefusedTest",
      "aCloseBeforeTheMoveLeavesNothingTest",
      "aMoveThatBeginsDuringTheCloseTest",
    ] {
      {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(
            env!("CARGO_MANIFEST_DIR"),
            &(named_mbt_config(SPEC, run, SEED)),
            MoveDriver::default(),
          )
        } else {
          run_test(MoveDriver::default(), named_mbt_config(SPEC, run, SEED))
        }
      }
      .unwrap_or_else(|err| panic!("{run}: {err:#}"));
    }
    let driver = MoveDriver::default();
    let reached = Arc::clone(&driver.reached);
    run_mbt("unstarted_queue_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(reached.external_waited.load(Ordering::Relaxed) > 0, "no trace blocked an external sender on move_lock");
      let waited_once_closed = reached.external_waited_once_closed.load(Ordering::Relaxed);
      assert!(waited_once_closed > 0, "no external sender waited on move_lock for a closed mailbox");
      assert!(reached.reentrant_sent.load(Ordering::Relaxed) > 0, "no trace sent re-entrantly from the custom queue");
      let reentrant_refused = reached.reentrant_refused_once_closed.load(Ordering::Relaxed);
      assert!(reentrant_refused > 0, "no closed mailbox refused a re-entrant send");
      assert!(reached.closed_during_the_move.load(Ordering::Relaxed) > 0, "no trace closed during the move");
      assert!(reached.drained_during_the_move.load(Ordering::Relaxed) > 0, "no trace drained while move held lock");
      assert!(reached.handed_back.load(Ordering::Relaxed) > 0, "no guardian found the mailbox closed during the move");
      assert!(reached.closed_before_the_move.load(Ordering::Relaxed) > 0, "no trace closed before the move");
      let called_back = reached.put_while_closing.load(Ordering::Relaxed);
      assert!(called_back > 0, "no queue called its mailbox back while closing");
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
          rust.guardian == Guardian::Moving
            && model.waiting.is_none()
            && rust.waiting.is_some()
            && model.queued.len() == rust.queued.len() + 1
        }),
        "StartExternalSend",
      ),
      (
        mutant("forgetWaitingExternalTest", "pure val replayMode = ForgetWaitingExternal", |model, rust| {
          rust.guardian == Guardian::Done && model.waiting.is_some() && rust.waiting.is_none()
        }),
        "AdvanceMove",
      ),
      (
        mutant("settleOnceClosedTest", "pure val replayMode = SettleOnceClosed", |model, rust| {
          rust.closed && (model.settled, rust.settled) == (true, false)
        }),
        "BeginMove",
      ),
      (
        mutant("putInsideTheGateTest", "pure val replayMode = PutInsideTheGate", |model, rust| {
          model.answer == Answer::Never && matches!(rust.answer, Answer::Taken | Answer::TurnedAway)
        }),
        "Put",
      ),
      (
        mutant("dropReentrantSendTest", "pure val replayMode = DropReentrantSend", |model, rust| {
          rust.closer == Closer::Open
            && model.refused.len() > rust.refused.len()
            && rust.in_buffer.len() == model.in_buffer.len() + 1
        }),
        "ReentrantSend",
      ),
      (
        mutant("refuseWithoutTheLockTest", "pure val replayMode = RefuseWithoutTheLock", |model, rust| {
          rust.closed
            && rust.guardian == Guardian::Moving
            && model.waiting.is_none()
            && rust.waiting.is_some()
            && model.refused.len() == rust.refused.len() + 1
        }),
        "StartExternalSend",
      ),
    ];
    assert_all_rejected(controls.iter().map(|(control, at)| {
      rejected_as_named(control.name, MoveDriver::default(), Some(*at), control.differs, |driver| {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, control.name, SEED)), driver)
        } else {
          run_test(driver, named_mbt_config(SPEC, control.name, SEED))
        }
      })
    }));
    assert_rejects_mutants_at_with_start(
      "unstarted_queue",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken() == "Init",
      MoveDriver::default,
    );
  });
}
