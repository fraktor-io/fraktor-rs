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
//! `Mailbox::close` on a thread of its own, which stops where it is about to
//! drain the queue, until the trace drains. The queue then sends a system
//! message to its own mailbox (#2528). A close that held the gate around the
//! drain, or that waited for a sender, would never return, and neither would a
//! send that took the gate.
//!
//! An attached actor's mailbox has the real `UnstartedQueue`, and its guardian
//! builds the queue with the real `Mailbox::build_unstarted_queue`.
//!
//! A sender reserves with the real `Mailbox::reserve_for_message`, as
//! `Mailbox::send` does, so before the actor has started it leaves its run to the
//! start (Pekko's `UnstartedCell.sendMessage`, `RepointableActorRef.scala:267-290`).
//! A run asks the real status before each message and then takes from the real
//! queue, and the end of a run lowers the real scheduled bit and reserves again
//! with the real `Mailbox::reserve`, as `MailboxRun::run` does.
//!
//! After each step the driver compares whether the queue is built, the phase
//! of each sender, of the close and of the run, where each message is and in
//! which order, the scheduled bit, the runs handed out, whether a sender asked
//! the queue for room, and what the mailbox answered its queue with the model.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::env;

use fraktor_actor_domain::actor::Address;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::queue_stops_test::{mismatch, Answer, At, CallingQueue, Stopping};
use super::{Keeper, Mailbox};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::dispatch::message_queue::{MessageQueue, UnboundedQueue, UnstartedQueue};
use crate::kernel::dispatch::{RunLimits, Throughput};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_at_with_start, dilated, finishes_within, named_mbt_config, pick_value,
  rejected_as_named, run_mbt, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/mailbox_closing_queue_impl.qnt";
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
  refused: BTreeSet<String>,
  built: bool,
  settled: bool,
  closer: Closer,
  closed: bool,
  scheduled: bool,
  pending_runs: i64,
  runner: Runner,
  waits_for_room: bool,
  answer: Answer,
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
      settled: bool,
      closer: i64,
      scheduled: bool,
      pending_runs: i64,
      runner: i64,
      waits_for_room: bool,
      answer: i64,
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
      refused: senders.iter().filter(|(_, sender)| sender.stage == REFUSED).map(|(name, _)| name.to_string()).collect(),
      built: spec.built,
      settled: spec.settled,
      closer,
      closed: closer != Closer::Open,
      scheduled: spec.scheduled,
      pending_runs: spec.pending_runs,
      runner,
      waits_for_room: spec.waits_for_room,
      answer: Answer::of_the_model(spec.answer),
    })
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
  handed_back: AtomicUsize,
}

fn name_of(envelope: &Envelope) -> String {
  envelope.message().downcast_ref::<String>().expect("a message of a sender of the model").clone()
}

struct ClosingDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  calling: Arc<CallingQueue>,
  sender: ActorRef,
  closing: Option<Stopping<Vec<Envelope>>>,
  phase: BTreeMap<String, Sender>,
  // The messages on the real queue, in the order the real queue took them.
  queue: Vec<String>,
  handled: Vec<String>,
  drained: Vec<String>,
  refused: BTreeSet<String>,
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
    let default_queue = || Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>);
    let unstarted = attached.then(|| Arc::new(UnstartedQueue::new(Box::new(default_queue), &SpinLockFactory)));
    let queue = match &unstarted {
      | Some(unstarted) => Arc::from(Box::new(Arc::clone(unstarted)) as Box<dyn MessageQueue>),
      | None => default_queue(),
    };
    let calling = Arc::new(CallingQueue::new(queue));
    let limits = RunLimits::new(Throughput::new(5));
    let refused = Mailbox::<Keeper>::recording_refused_route();
    let mailbox = Mailbox::for_actor(Arc::clone(&calling) as _, limits, Weak::new(), refused);
    let mailbox = Arc::new(match unstarted {
      | Some(unstarted) => mailbox.with_unstarted_queue(unstarted).with_deferred_start(true),
      | None => mailbox,
    });
    calling.way_back.lead_to(&mailbox);
    Self {
      reached: Arc::default(),
      mailbox,
      calling,
      sender: next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring())),
      closing: None,
      phase: SENDERS.iter().map(|name| (name.to_string(), Sender::Idle)).collect(),
      queue: Vec::new(),
      handled: Vec::new(),
      drained: Vec::new(),
      refused: BTreeSet::new(),
      built_late: false,
      closer: Closer::Open,
      pending_runs: 0,
      runner: Runner::Waiting,
    }
  }

  /// The guardian's turn: builds the queue, hands out the first run, and starts
  /// the actor, which makes up each reservation that a sender has left to it, in
  /// the order of `Mailbox::point_and_enqueue_create`. The model has no `Create`,
  /// so the first run is there only for what was kept.
  fn build(&mut self) -> Result {
    self.built_late = self.closer != Closer::Open;
    let mut handed_back = Vec::new();
    let moved = self.mailbox.build_unstarted_queue(
      &ActorRef::ignore(),
      |refused| handed_back.push(name_of(&refused.into_one())),
      |_| {},
    );
    if moved.creation_failure.is_some() {
      return Err(mismatch("the build threw".into()).into());
    }
    self.reached.handed_back.fetch_add(handed_back.len(), Ordering::Relaxed);
    self.queue.retain(|name| !handed_back.contains(name));
    for name in handed_back {
      if self.phase[&name] == Sender::Done {
        self.phase.insert(name.clone(), Sender::Refused);
      }
      self.refused.insert(name);
    }
    // The reservation of `Mailbox::attach`. The one at the end of a run leaves what waits for
    // the start alone (#3932).
    let first_run = Mailbox::reserve_run(&self.mailbox);
    self.hand_out(first_run.is_some());
    for _ in 0..self.mailbox.started.publish() {
      self.reserve_for_sender();
    }
    Ok(())
  }

  fn send(&mut self, name: String) -> Result {
    let phase = match self.mailbox.enqueue(Envelope::without_recipient(Message::new(name.clone()), self.sender.clone()))
    {
      | Ok(()) => {
        if self.closer == Closer::Closing {
          self.reached.sent_while_closing.fetch_add(1, Ordering::Relaxed);
        }
        self.queue.push(name.clone());
        Sender::Reserving
      },
      | Err(refused) => {
        let refused = refused.into_one();
        if name_of(&refused) != name {
          return Err(mismatch(format!("{name} got the message of {} back", name_of(&refused))).into());
        }
        self.reached.refused.fetch_add(1, Ordering::Relaxed);
        self.reached.refused_by_a_late_queue.fetch_add(usize::from(self.built_late), Ordering::Relaxed);
        self.refused.insert(name.clone());
        Sender::Refused
      },
    };
    self.phase.insert(name, phase);
    Ok(())
  }

  /// The real reservation of a sender. The driver takes the steps of the run
  /// itself, and the scheduled bit stays set when the run is dropped.
  fn reserve_for_sender(&mut self) {
    let run = Mailbox::reserve_for_message(&self.mailbox);
    self.hand_out(run.is_some());
  }

  fn hand_out(&mut self, is_reserved: bool) {
    self.pending_runs += i64::from(is_reserved);
  }

  fn take_message(&mut self) {
    self.runner = Runner::Running;
    let Some(envelope) = self.mailbox.queue.dequeue(None) else {
      self.reached.drained_under_the_run.fetch_add(self.drained.len(), Ordering::Relaxed);
      return;
    };
    if self.closer == Closer::Closing {
      self.reached.taken_while_closing.fetch_add(1, Ordering::Relaxed);
    }
    self.queue.retain(|name| *name != name_of(&envelope));
    self.handled.push(name_of(&envelope));
  }

  /// Starts the close, and returns once it is about to drain.
  fn close(&mut self) -> Result {
    let mailbox = Arc::clone(&self.mailbox);
    let closing = Stopping::start(&[At::Drain], move || mailbox.close().messages.into_iter().collect());
    if closing.next_stop()? != Some(At::Drain) {
      return Err(mismatch("the close drained nothing".into()).into());
    }
    self.closing = Some(closing);
    self.closer = Closer::Closing;
    Ok(())
  }

  fn drain(&mut self) -> Result {
    let closing = self.closing.take().ok_or_else(|| mismatch("no close is on its way".into()))?;
    if let Some(at) = closing.goes_on()? {
      return Err(mismatch(format!("the close stops once more, at {at:?}")).into());
    }
    self.drained = closing.ends()?.iter().map(name_of).collect();
    self.queue.retain(|name| !self.drained.contains(name));
    self.closer = Closer::Closed;
    Ok(())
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
      refused: driver.refused.clone(),
      built: driver.mailbox.is_pointed(),
      settled: driver.mailbox.is_settled(),
      closer: driver.closer,
      closed: driver.mailbox.is_closed(),
      scheduled: driver.mailbox.status.is_scheduled(),
      pending_runs: driver.pending_runs,
      runner: driver.runner,
      waits_for_room: driver.calling.asked_for_room.load(Ordering::Relaxed),
      answer: driver.calling.way_back.answer(),
    })
  }
}

impl ReplayDriver for ClosingDriver {
  type State = ClosingState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::new(pick_value(step, "attached")?) };
      },
      | "Build" => self.build()?,
      | "Send" => self.send(pick_value(step, "s")?)?,
      | "Reserve" => {
        self.reserve_for_sender();
        let name = pick_value(step, "s")?;
        let phase = if self.refused.contains(&name) { Sender::Refused } else { Sender::Done };
        self.phase.insert(name, phase);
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
        let is_reserved = self.mailbox.reserve();
        self.hand_out(is_reserved);
        if is_reserved {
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

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClosingDriver {
  type State = ClosingState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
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
      "aQueueBuiltDuringTheCloseHandsBackWhatWasKeptTest",
    ] {
      let driver = ClosingDriver { reached: Arc::clone(&in_the_runs), ..ClosingDriver::default() };
      {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, run, SEED)), driver)
        } else {
          run_test(driver, named_mbt_config(SPEC, run, SEED))
        }
      }
      .unwrap_or_else(|err| panic!("{run}: {err:#}"));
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
      let handed_back = reached.handed_back.load(Ordering::Relaxed);
      assert!(handed_back > 0, "no guardian built a queue between the steps of a close with a message kept");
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
          rust.closed && (model.settled, rust.settled) == (true, false)
        }),
        "Build",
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
      (
        mutant("drainInsideTheGateTest", "pure val replayMode = DrainInsideTheGate", |model, rust| {
          (model.answer, rust.answer) == (Answer::Never, Answer::TurnedAway)
        }),
        "Drain",
      ),
    ];
    assert_all_rejected(controls.iter().map(|(control, at)| {
      rejected_as_named(control.name, ClosingDriver::default(), Some(*at), control.differs, |driver| {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, control.name, SEED)), driver)
        } else {
          run_test(driver, named_mbt_config(SPEC, control.name, SEED))
        }
      })
    }));
    assert_rejects_mutants_at_with_start(
      "mailbox_closing_queue",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &controls,
      |step| step.action_taken() == "Init",
      ClosingDriver::default,
    );
  });
}
