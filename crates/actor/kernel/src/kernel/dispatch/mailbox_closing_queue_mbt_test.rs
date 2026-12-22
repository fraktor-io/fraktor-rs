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

//! Model-based tests that replay `specs/mailbox_closing_queue.qnt` traces
//! against a real mailbox with the default queue via `quint-connect` (#95).
//!
//! A send is the real `Mailbox::enqueue`. A close is one call of the real
//! `Mailbox::close` on a thread of its own, which stops inside the gate where
//! it is about to drain the queue, until the trace drains. A send that took
//! the gate, or a close that waited for a sender, would never return.
//!
//! An attached actor's mailbox has the real `UnstartedQueue`, and its guardian
//! builds the queue with the real `Mailbox::build_unstarted_queue`.
//!
//! A reservation is the real `Mailbox::reserve`. A run asks the real status
//! before each message and then takes from the real queue, and the end of a run
//! lowers the real scheduled bit and reserves again, as `MailboxRun::run` does.
//!
//! After each step the driver compares whether the queue is built, the phase
//! of each sender, of the close and of the run, where each message is and in
//! which order, the scheduled bit, the runs handed out, and whether a sender
//! asked the queue for room with the model.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::result;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::env;
use std::io;
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

use fraktor_actor_kernel_domain::actor::Address;
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{Keeper, Mailbox};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue};
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_value,
  rejected_as_named, run_mbt, TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/mailbox_closing_queue.qnt";
const SEED: &str = "0x95";
const SAMPLES: usize = 3_000;
const STEPS: usize = 16;
// A send that waited for the gate would wait for the close, which waits for
// this thread.
const DEADLINE: Duration = Duration::from_secs(300);
const SENDERS: [&str; 2] = ["s1", "s2"];

// The model's stages of a message.
const QUEUED: i64 = 1;
const HANDLED: i64 = 2;
const DRAINED: i64 = 3;
const REFUSED: i64 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sender {
  Idle,
  Reserving,
  Done,
  Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closer {
  Open,
  Closing,
  Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Runner {
  Waiting,
  Running,
  Taking,
  Rescheduling,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ClosingState {
  phase: BTreeMap<String, Sender>,
  queue: Vec<String>,
  handled: Vec<String>,
  drained: Vec<String>,
  built: bool,
  closer: Closer,
  closed: bool,
  scheduled: bool,
  pending_runs: i64,
  runner: Runner,
  waits_for_room: bool,
}

impl<'de> Deserialize<'de> for ClosingState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct SpecSender {
      phase: i64,
      stage: i64,
      place: i64,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spec {
      s1: SpecSender,
      s2: SpecSender,
      built: bool,
      closer: i64,
      scheduled: bool,
      pending_runs: i64,
      runner: i64,
      waits_for_room: bool,
    }
    let spec = Spec::deserialize(deserializer)?;
    let senders = [("s1", spec.s1), ("s2", spec.s2)];
    let sender = |sender: &SpecSender| match (sender.phase, sender.stage) {
      | (0, _) => Sender::Idle,
      | (1, _) => Sender::Reserving,
      | (2, REFUSED) => Sender::Refused,
      | (2, _) => Sender::Done,
      | other => panic!("unexpected phase and stage {other:?} of a sender"),
    };
    let in_places = |stage| {
      let there = senders.iter().filter(|(_, sender)| sender.stage == stage);
      there.map(|(name, sender)| (sender.place, name.to_string())).collect::<BTreeMap<_, _>>().into_values().collect()
    };
    let closer = match spec.closer {
      | 0 => Closer::Open,
      | 1 => Closer::Closing,
      | 2 => Closer::Closed,
      | other => panic!("unexpected closer phase {other}"),
    };
    let runner = match spec.runner {
      | 0 => Runner::Waiting,
      | 1 => Runner::Running,
      | 2 => Runner::Taking,
      | 3 => Runner::Rescheduling,
      | other => panic!("unexpected runner phase {other}"),
    };
    Ok(Self {
      phase: senders.iter().map(|(name, spec)| (name.to_string(), sender(spec))).collect(),
      queue: in_places(QUEUED),
      handled: in_places(HANDLED),
      drained: in_places(DRAINED),
      built: spec.built,
      closer,
      closed: closer != Closer::Open,
      scheduled: spec.scheduled,
      pending_runs: spec.pending_runs,
      runner,
      waits_for_room: spec.waits_for_room,
    })
  }
}

/// The default queue, whose drain tells the driver that the close is there
/// and goes on when the driver lets it, or is gone. It notes a sender that asks
/// it for room.
struct HeldDrain {
  queue: UnboundedQueue,
  reached: Mutex<mpsc::Sender<()>>,
  go_on: Mutex<mpsc::Receiver<()>>,
  asked_for_room: Arc<AtomicBool>,
}

impl MessageQueue for HeldDrain {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.asked_for_room.store(true, Ordering::Relaxed);
    self.queue.wait_for_room(spent)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.reached.lock().unwrap().send(()).ok();
    self.go_on.lock().unwrap().recv().ok();
    self.queue.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.queue.closes_on_drain()
  }
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  sent_while_closing: AtomicUsize,
  refused: AtomicUsize,
  refused_by_a_late_queue: AtomicUsize,
  rescheduled: AtomicUsize,
  taken_while_closing: AtomicUsize,
  drained_under_the_run: AtomicUsize,
}

fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

fn name_of(envelope: &Envelope) -> String {
  envelope.message().downcast_ref::<String>().expect("a message of a sender of the model").clone()
}

struct ClosingDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  sender: ActorRef,
  at_the_drain: mpsc::Receiver<()>,
  let_it_drain: mpsc::Sender<()>,
  asked_for_room: Arc<AtomicBool>,
  closing: Option<JoinHandle<Vec<String>>>,
  phase: BTreeMap<String, Sender>,
  // The messages on the real queue, in the order the real queue took them.
  queue: Vec<String>,
  // Copies of what the second sender sent, so that its envelope waits beside
  // its message and that of the first one inside.
  copies: Vec<Message>,
  handled: Vec<String>,
  drained: Vec<String>,
  built_late: bool,
  closer: Closer,
  pending_runs: i64,
  runner: Runner,
}

impl Default for ClosingDriver {
  fn default() -> Self {
    Self::new(false)
  }
}

impl ClosingDriver {
  fn new(attached: bool) -> Self {
    let root = RootActorPath::new(Address::new("fraktor", "mailbox-closing-queue-mbt"));
    let (reached, at_the_drain) = mpsc::channel();
    let (let_it_drain, go_on) = mpsc::channel();
    let asked_for_room = Arc::new(AtomicBool::new(false));
    let queue: Arc<dyn MessageQueue> = Arc::new(HeldDrain {
      queue: UnboundedQueue::new(&SpinLockFactory),
      reached: Mutex::new(reached),
      go_on: Mutex::new(go_on),
      asked_for_room: Arc::clone(&asked_for_room),
    });
    let mailbox = |queue| {
      let limits = RunLimits::new(Throughput::new(5));
      let refused = Mailbox::<Keeper>::recording_refused_route();
      Mailbox::for_actor(queue, limits, &SpinLockFactory, Weak::new(), refused)
    };
    let mailbox = if attached {
      let unstarted = Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&queue))));
      mailbox(Arc::new(Arc::clone(&unstarted))).with_unstarted_queue(unstarted).with_deferred_start(true)
    } else {
      mailbox(queue)
    };
    Self {
      reached: Arc::default(),
      mailbox: Arc::new(mailbox),
      sender: next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary)),
      at_the_drain,
      let_it_drain,
      asked_for_room,
      closing: None,
      phase: SENDERS.iter().map(|name| (name.to_string(), Sender::Idle)).collect(),
      queue: Vec::new(),
      copies: Vec::new(),
      handled: Vec::new(),
      drained: Vec::new(),
      built_late: false,
      closer: Closer::Open,
      pending_runs: 0,
      runner: Runner::Waiting,
    }
  }

  /// The guardian's turn: builds the queue, starts the actor and reserves the
  /// mailbox for what was kept.
  fn build(&mut self) -> Result {
    self.built_late = self.closer == Closer::Closed;
    if self.built_late {
      self.let_it_drain.send(())?;
    }
    let thrown = self.mailbox.build_unstarted_queue(|refused| panic!("{} came back", name_of(&refused)));
    if thrown.is_some() {
      return Err(mismatch("the build threw".into()).into());
    }
    self.mailbox.started.store(true, Ordering::Release);
    self.reserve();
    Ok(())
  }

  fn send(&mut self, name: String) -> Result {
    let message = Message::new(name.clone());
    self.copies.extend((name == SENDERS[1]).then(|| message.clone()));
    let phase = match self.mailbox.enqueue(Envelope::without_recipient(message, self.sender.clone())) {
      | Ok(()) => {
        if self.closer == Closer::Closing {
          self.reached.sent_while_closing.fetch_add(1, Ordering::Relaxed);
        }
        self.queue.push(name.clone());
        Sender::Reserving
      },
      | Err(refused) if name_of(&refused) == name => {
        self.reached.refused.fetch_add(1, Ordering::Relaxed);
        self.reached.refused_by_a_late_queue.fetch_add(usize::from(self.built_late), Ordering::Relaxed);
        Sender::Refused
      },
      | Err(refused) => return Err(mismatch(format!("{name} got the message of {} back", name_of(&refused))).into()),
    };
    self.phase.insert(name, phase);
    Ok(())
  }

  /// The real reservation of a sender or of the end of a run.
  fn reserve(&mut self) -> bool {
    let handed_out = self.mailbox.reserve();
    self.pending_runs += i64::from(handed_out);
    handed_out
  }

  fn take_message(&mut self) {
    self.runner = Runner::Running;
    let Some(envelope) = self.mailbox.queue.dequeue() else {
      self.reached.drained_under_the_run.fetch_add(self.drained.len(), Ordering::Relaxed);
      return;
    };
    if self.closer == Closer::Closing {
      self.reached.taken_while_closing.fetch_add(1, Ordering::Relaxed);
    }
    self.queue.retain(|name| *name != name_of(&envelope));
    self.handled.push(name_of(&envelope));
  }

  fn close(&mut self) -> Result {
    let mailbox = Arc::clone(&self.mailbox);
    let close = move || mailbox.close().messages.iter().map(name_of).collect();
    if !self.mailbox.is_pointed() {
      self.closed_with(close());
      return Ok(());
    }
    self.closing = Some(thread::spawn(close));
    self.at_the_drain.recv_timeout(dilated(Duration::from_secs(5)))?;
    self.closer = Closer::Closing;
    Ok(())
  }

  fn drain(&mut self) -> Result {
    self.let_it_drain.send(())?;
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    let drained = closing.join().map_err(|_| mismatch("the close panicked".into()))?;
    self.closed_with(drained);
    Ok(())
  }

  fn closed_with(&mut self, drained: Vec<String>) {
    self.queue.retain(|name| !drained.contains(name));
    self.drained = drained;
    self.closer = Closer::Closed;
  }
}

impl State<ClosingDriver> for ClosingState {
  fn from_driver(driver: &ClosingDriver) -> Result<Self> {
    // A count would move the messages, so this asks only whether there is one.
    if driver.mailbox.has_messages() == driver.queue.is_empty() {
      return Err(mismatch(format!("the real queue disagrees that it holds {:?}", driver.queue)).into());
    }
    Ok(Self {
      phase: driver.phase.clone(),
      queue: driver.queue.clone(),
      handled: driver.handled.clone(),
      drained: driver.drained.clone(),
      built: driver.mailbox.is_pointed(),
      closer: driver.closer,
      closed: driver.mailbox.is_closed(),
      scheduled: driver.mailbox.status.is_scheduled(),
      pending_runs: driver.pending_runs,
      runner: driver.runner,
      waits_for_room: driver.asked_for_room.load(Ordering::Relaxed),
    })
  }
}

impl Driver for ClosingDriver {
  type State = ClosingState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::new(pick_value(step, "attached")?) };
      },
      | "Build" => self.build()?,
      | "Send" => self.send(pick_value(step, "s")?)?,
      | "Reserve" => {
        self.reserve();
        self.phase.insert(pick_value(step, "s")?, Sender::Done);
      },
      | "StartRun" => {
        self.pending_runs -= 1;
        self.runner = Runner::Running;
      },
      | "LookAtTheStatus" if self.mailbox.status.should_process_message() => self.runner = Runner::Taking,
      | "LookAtTheStatus" => {},
      | "TakeMessage" => self.take_message(),
      | "EndRun" => {
        self.mailbox.set_as_idle();
        self.runner = Runner::Rescheduling;
      },
      | "RescheduleRun" => {
        if self.reserve() {
          self.reached.rescheduled.fetch_add(1, Ordering::Relaxed);
        }
        self.runner = Runner::Waiting;
      },
      | "Close" => self.close()?,
      | "Drain" => self.drain()?,
      | other => return Err(mismatch(format!("unexpected action `{other}` of the closing mailbox")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_closing_queue_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of mailbox_closing_queue", || {
    let in_the_runs = Arc::<Reached>::default();
    for run in [
      "aSendDuringTheCloseIsDrainedTest",
      "aSendAfterTheDrainIsRefusedTest",
      "theEndOfARunReservesForTheRestTest",
      "aRunTakesOneMessageOnceTheStatusHasClosedTest",
      "aDrainLeavesTheRunNothingTest",
      "theBuiltQueueTakesWhatWasKeptTest",
      "aQueueBuiltAfterTheCloseTakesNothingTest",
    ] {
      let driver = ClosingDriver { reached: Arc::clone(&in_the_runs), ..ClosingDriver::default() };
      run_test(driver, named_mbt_config(SPEC, run, SEED)).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    }
    let taken = in_the_runs.taken_while_closing.load(Ordering::Relaxed);
    assert!(taken > 0, "no run took a message once the status had closed");
    let drained = in_the_runs.drained_under_the_run.load(Ordering::Relaxed);
    assert!(drained > 0, "no close drained the queue between a run's look and its take");
    let driver = ClosingDriver::default();
    let reached = Arc::clone(&driver.reached);
    run_mbt("mailbox_closing_queue_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(reached.sent_while_closing.load(Ordering::Relaxed) > 0, "no trace sent between the steps of a close");
      assert!(reached.refused.load(Ordering::Relaxed) > 0, "no trace sent after the drain");
      let late = reached.refused_by_a_late_queue.load(Ordering::Relaxed);
      assert!(late > 0, "no trace sent to a queue built after the close");
      assert!(reached.rescheduled.load(Ordering::Relaxed) > 0, "no trace reserved again at the end of a run");
    }
  });
}

type Mutant = TraceMutant<'static, ClosingState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// mailbox must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_closing_queue_mbt_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of mailbox_closing_queue", || {
    let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
    let controls = [
      (
        mutant("acceptAfterTheDrainTest", "pure val replayMode = AcceptAfterTheDrain", |model, rust| {
          model.closer == Closer::Closed && model.queue.len() == 1 && rust.queue.is_empty()
        }),
        "Send",
      ),
      (
        mutant("refuseOnceClosedTest", "pure val replayMode = RefuseOnceClosed", |model, rust| {
          model.closer == Closer::Closing && rust.queue.len() == model.queue.len() + 1
        }),
        "Send",
      ),
      (
        mutant("skipTheDrainTest", "pure val replayMode = SkipTheDrain", |model, rust| {
          model.drained.is_empty() && model.queue == rust.drained
        }),
        "Drain",
      ),
      (
        mutant("skipRescheduleTest", "pure val replayMode = SkipReschedule", |model, rust| {
          (model.scheduled, model.pending_runs, rust.scheduled, rust.pending_runs) == (false, 0, true, 1)
        }),
        "RescheduleRun",
      ),
      (
        mutant("buildOpenTest", "pure val replayMode = BuildOpen", |model, rust| {
          (model.built, model.closer) == (true, Closer::Closed) && model.queue.len() == 1 && rust.queue.is_empty()
        }),
        "Send",
      ),
      (
        mutant("takeFromAClosedMailboxTest", "pure val replayMode = TakeFromAClosedMailbox", |model, rust| {
          rust.closed && (model.runner, rust.runner) == (Runner::Taking, Runner::Running)
        }),
        "LookAtTheStatus",
      ),
      (
        mutant("waitForRoomOnceRefusedTest", "pure val replayMode = WaitForRoomOnceRefused", |model, rust| {
          rust.closed && (model.waits_for_room, rust.waits_for_room) == (true, false)
        }),
        "Send",
      ),
    ];
    assert_all_rejected(controls.iter().map(|(control, at)| {
      rejected_as_named(control.name, ClosingDriver::default(), Some(*at), control.differs, |driver| {
        run_test(driver, named_mbt_config(SPEC, control.name, SEED))
      })
    }));
    assert_rejects_mutants_at_with_start(
      "mailbox_closing_queue",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken == "Init",
      ClosingDriver::default,
    );
  });
}
