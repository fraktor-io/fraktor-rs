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

//! Model-based tests that replay `specs/impl/system_message_list_impl.qnt` traces
//! against the system messages of a real mailbox via `quint-connect` (#2439, #2440).
//!
//! Each step of the model is a step of the real calls:
//!
//! - A sender takes the two steps of a real push, `link` and `publish`, and
//!   stops between them for as long as the trace says.
//! - Whoever looks at whether the mailbox needs a run calls
//!   `Mailbox::try_schedule`, which sets the scheduled bit and hands the run
//!   out.
//! - The run takes the list into a local batch and handles messages in FIFO
//!   order. On unwind, the local batch is dropped as in Pekko
//!   (`Mailbox.scala:305-318`), while newer arrivals stay on the list.
//! - A close takes the two steps of `Mailbox::close` that change the status and
//!   the list.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;
use core::ops::ControlFlow;
use core::ptr;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::env;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as RunnerConfig, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, Next};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::{AtomicList, EarliestFirst, ListNode, CLOSED, NONE};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_with_main_and_start, named_mbt_config, pick_i64, rejected_as_named,
  run_mbt, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/system_message_list_impl.qnt";
const MAIN: &str = "system_message_list";
const SEED: &str = "0x2439";
const SAMPLES: usize = 3_000;
const MUTANT_SAMPLES: usize = 1_000;
const STEPS: usize = 20;

const SENDERS: [i64; 3] = [1, 2, 3];

// The model's front of an empty and of a closed list.
const NO_MESSAGE: i64 = 0;
const MARK: i64 = 4;

// The model's outcomes of handling a message.
const RETURNS: i64 = 0;
const CLOSES_THE_MAILBOX: i64 = 1;
const UNWINDS: i64 = 2;

// The model's stages of a message that the driver tells apart by name.
const LINKED: i64 = 1;
const TAKEN: i64 = 3;
const HANDLED: i64 = 4;
const DEAD_LETTERED: i64 = 5;
const REFUSED: i64 = 6;
const DROPPED: i64 = 7;
// Only a mutant loses a message.
const LOST: i64 = 8;

struct Bystander;

impl MailboxCell for Bystander {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

fn mailbox() -> Arc<Mailbox<Bystander>> {
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  Arc::new(Mailbox::new(Bystander, queue, RunLimits::new(Throughput::new(1))))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
  Idle,
  Linked,
  Pushed,
  Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunStep {
  NoRun,
  Waits,
  Handles,
  Closes,
  Ends,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ListState {
  front: i64,
  phase: BTreeMap<i64, Phase>,
  // The front that each sender on its way is linked to.
  seen: BTreeMap<i64, i64>,
  batch: Vec<i64>,
  handled: Vec<i64>,
  dead_letters: Vec<i64>,
  dropped: Vec<i64>,
  run: RunStep,
  scheduled: bool,
  closed: bool,
  looks: i64,
}

impl<'de> Deserialize<'de> for ListState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Message {
      stage: i64,
      earlier: i64,
      place: i64,
    }
    #[derive(Deserialize)]
    struct Spec {
      front: i64,
      m1: Message,
      m2: Message,
      m3: Message,
      closed: bool,
      #[serde(rename = "theRun")]
      run: i64,
      looks: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let messages = [(1, spec.m1), (2, spec.m2), (3, spec.m3)];
    let phase = |stage| match stage {
      | 0 => Phase::Idle,
      | LINKED => Phase::Linked,
      | 2..=DEAD_LETTERED | DROPPED | LOST => Phase::Pushed,
      | REFUSED => Phase::Refused,
      | other => panic!("unexpected stage {other} of a message"),
    };
    let in_places = |stage| {
      let there = messages.iter().filter(|(_, message)| message.stage == stage);
      there.map(|(sender, message)| (message.place, *sender)).collect::<BTreeMap<_, _>>().into_values().collect()
    };
    let run = match spec.run {
      | 0 => RunStep::NoRun,
      | 1 => RunStep::Waits,
      | 2 => RunStep::Handles,
      | 3 => RunStep::Closes,
      | 4 => RunStep::Ends,
      | other => panic!("unexpected run {other}"),
    };
    Ok(Self {
      front: spec.front,
      phase: messages.iter().map(|(sender, message)| (*sender, phase(message.stage))).collect(),
      seen: messages.iter().filter(|(_, m)| m.stage == LINKED).map(|(sender, m)| (*sender, m.earlier)).collect(),
      batch: in_places(TAKEN),
      handled: in_places(HANDLED),
      dead_letters: in_places(DEAD_LETTERED),
      dropped: in_places(DROPPED),
      run,
      scheduled: run != RunStep::NoRun,
      closed: spec.closed,
      looks: spec.looks,
    })
  }
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  /// A compare-and-set that failed, after which its sender tried again.
  relinked: AtomicUsize,
  refused: AtomicUsize,
  /// A look that made the mailbox run again after a run had ended.
  run_again: AtomicUsize,
  /// An unwinding run that dropped remaining taken messages.
  dropped_on_unwind: AtomicUsize,
}

fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

fn message_of(sender: i64) -> SystemMessage {
  match sender {
    | 1 => SystemMessage::Create { failure: None },
    | 2 => SystemMessage::Suspend,
    | 3 => SystemMessage::Terminate,
    | other => panic!("the model has no sender {other}"),
  }
}

fn sender_of(message: &SystemMessage) -> i64 {
  match message {
    | SystemMessage::Create { .. } => 1,
    | SystemMessage::Suspend => 2,
    | SystemMessage::Terminate => 3,
    | other => panic!("no sender sends {other:?}"),
  }
}

type Batch = EarliestFirst<SystemMessage>;

/// Reads whose messages `batch` holds, and links the same nodes as they were.
fn read(batch: Batch) -> (Vec<i64>, Batch) {
  let mut nodes: Vec<_> = batch.reversed().collect();
  nodes.reverse();
  let senders = nodes.iter().map(|node| sender_of(&node.value)).collect();
  let scratch = AtomicList::new();
  for node in nodes {
    let node = scratch.link(node);
    assert!(matches!(scratch.publish(node), ControlFlow::Break(Ok(()))), "nobody else has the scratch list");
  }
  (senders, scratch.take().reversed())
}

struct ListDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Bystander>>,
  unsent: BTreeMap<i64, Box<ListNode<SystemMessage>>>,
  address: BTreeMap<i64, usize>,
  on_their_way: BTreeMap<i64, Box<ListNode<SystemMessage>>>,
  phase: BTreeMap<i64, Phase>,
  batch: Batch,
  held: Vec<i64>,
  handled: Vec<i64>,
  routed_by_the_run: Vec<i64>,
  routed_by_the_close: Vec<i64>,
  dropped: Vec<i64>,
  run: RunStep,
  ended_runs: usize,
  looks: i64,
}

impl Default for ListDriver {
  fn default() -> Self {
    let unsent: BTreeMap<_, _> = SENDERS.iter().map(|sender| (*sender, ListNode::new(message_of(*sender)))).collect();
    Self {
      reached: Arc::default(),
      mailbox: mailbox(),
      address: unsent.iter().map(|(sender, node)| (*sender, ptr::from_ref(&**node).addr())).collect(),
      unsent,
      on_their_way: BTreeMap::new(),
      phase: SENDERS.iter().map(|sender| (*sender, Phase::Idle)).collect(),
      batch: Batch::default(),
      held: Vec::new(),
      handled: Vec::new(),
      routed_by_the_run: Vec::new(),
      routed_by_the_close: Vec::new(),
      dropped: Vec::new(),
      run: RunStep::NoRun,
      ended_runs: 0,
      looks: 0,
    }
  }
}

impl ListDriver {
  /// The model's name for a real front.
  fn front_of(&self, real: usize) -> Result<i64> {
    match real {
      | NONE => Ok(NO_MESSAGE),
      | CLOSED => Ok(MARK),
      | real => {
        let named = self.address.iter().find(|(_, address)| **address == real).map(|(sender, _)| *sender);
        Ok(named.ok_or_else(|| mismatch(format!("no node of the model is at the front {real:#x}")))?)
      },
    }
  }

  fn link(&mut self, sender: i64) -> Result {
    let node = self.unsent.remove(&sender).ok_or_else(|| mismatch(format!("sender {sender} has begun before")))?;
    self.on_their_way.insert(sender, self.mailbox.system.link(node));
    self.phase.insert(sender, Phase::Linked);
    Ok(())
  }

  fn publish(&mut self, sender: i64) -> Result {
    let node = self.on_their_way.remove(&sender).ok_or_else(|| mismatch(format!("sender {sender} has no node")))?;
    match self.mailbox.system.publish(node) {
      | ControlFlow::Break(Ok(())) => {
        self.phase.insert(sender, Phase::Pushed);
        self.looks += 1;
      },
      | ControlFlow::Break(Err(refused)) => {
        if sender_of(&refused) != sender {
          return Err(mismatch(format!("sender {sender} got {refused:?} back")).into());
        }
        self.reached.refused.fetch_add(1, Ordering::Relaxed);
        self.phase.insert(sender, Phase::Refused);
      },
      | ControlFlow::Continue(node) => {
        self.reached.relinked.fetch_add(1, Ordering::Relaxed);
        self.on_their_way.insert(sender, node);
      },
    }
    Ok(())
  }

  fn look(&mut self) {
    self.looks -= 1;
    if let Some(run) = Mailbox::try_schedule(&self.mailbox) {
      drop(run);
      self.run = RunStep::Waits;
      if self.ended_runs > 0 {
        self.reached.run_again.fetch_add(1, Ordering::Relaxed);
      }
    }
  }

  fn holds(&mut self, batch: Batch) {
    (self.held, self.batch) = read(batch);
  }

  fn take(&mut self) {
    if self.batch.is_empty() {
      let taken = self.mailbox.system.take().reversed();
      self.holds(taken);
    }
    self.run = if self.batch.is_empty() { RunStep::Ends } else { RunStep::Handles };
  }

  fn handle(&mut self, outcome: i64) -> Result {
    let message = if self.mailbox.status.is_closed() { None } else { self.batch.next() };
    let message = message.ok_or_else(|| mismatch("the run gets no message".into()))?;
    self.handled.push(sender_of(&message));
    let rest = mem::take(&mut self.batch);
    match outcome {
      | RETURNS => {
        self.holds(rest);
        self.run = RunStep::Handles;
      },
      | CLOSES_THE_MAILBOX => {
        self.holds(rest);
        self.set_closed_bit()?;
        self.run = RunStep::Closes;
      },
      | UNWINDS => {
        let dropped: Vec<i64> = rest.map(|message| sender_of(&message)).collect();
        if !dropped.is_empty() {
          self.reached.dropped_on_unwind.fetch_add(1, Ordering::Relaxed);
        }
        self.dropped.extend(dropped);
        self.held.clear();
        self.run = RunStep::Ends;
      },
      | other => return Err(mismatch(format!("unexpected outcome {other} of a message")).into()),
    }
    Ok(())
  }

  fn route_rest(&mut self) -> Result {
    if !self.mailbox.status.is_closed() {
      return Err(mismatch("route_rest called while mailbox is open".into()).into());
    }
    let rest = mem::take(&mut self.batch);
    self.routed_by_the_run.extend(rest.map(|message| sender_of(&message)));
    self.held.clear();
    self.run = RunStep::Ends;
    Ok(())
  }

  fn set_closed_bit(&self) -> Result {
    if self.mailbox.status.become_closed() {
      Ok(())
    } else {
      Err(mismatch("the mailbox was closed before".into()).into())
    }
  }

  fn put_mark(&mut self) {
    let held = self.mailbox.system.close().reversed();
    self.routed_by_the_close.extend(held.map(|message| sender_of(&message)));
    if self.run == RunStep::Closes {
      self.run = RunStep::Handles;
    }
  }

  fn clear_bit(&mut self) {
    self.mailbox.set_as_idle();
    self.run = RunStep::NoRun;
    self.ended_runs += 1;
    self.looks += 1;
  }
}

impl State<ListDriver> for ListState {
  fn from_driver(driver: &ListDriver) -> Result<Self> {
    let on_their_way = driver.on_their_way.iter();
    Ok(Self {
      front: driver.front_of(driver.mailbox.system.front())?,
      phase: driver.phase.clone(),
      seen: on_their_way
        .map(|(sender, node)| Ok((*sender, driver.front_of(node.linked_to())?)))
        .collect::<Result<_>>()?,
      batch: driver.held.clone(),
      handled: driver.handled.clone(),
      dead_letters: [&driver.routed_by_the_run[..], &driver.routed_by_the_close].concat(),
      dropped: driver.dropped.clone(),
      run: driver.run,
      scheduled: driver.mailbox.status.is_scheduled(),
      closed: driver.mailbox.is_closed(),
      looks: driver.looks,
    })
  }
}

impl ReplayDriver for ListDriver {
  type State = ListState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "Link" => self.link(pick_i64(step, "s")?)?,
      | "Publish" => self.publish(pick_i64(step, "s")?)?,
      | "Look" => self.look(),
      | "Take" => self.take(),
      | "Handle" => self.handle(pick_i64(step, "outcome")?)?,
      | "RouteRest" => self.route_rest()?,
      | "ClearBit" => self.clear_bit(),
      | "SetClosedBit" => self.set_closed_bit()?,
      | "PutMark" => self.put_mark(),
      | other => return Err(mismatch(format!("unexpected action `{other}` of the system message list")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ListDriver {
  type State = ListState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config_for(run: &str) -> RunnerConfig<TestConfig> {
  let mut config = named_mbt_config(SPEC, run, SEED);
  config.gen_config.main = Some(String::from(MAIN));
  config
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_message_list_mbt() {
  let in_the_runs = Arc::<Reached>::default();
  for run in [
    "aStoppedSenderHoldsUpNobodyTest",
    "aMessageAtTheEndOfARunGetsARunTest",
    "aMessageThatClosesTheMailboxTest",
    "aStoppedSenderIsRefusedAfterTheCloseTest",
    "aCloseFromOutsideLeavesTheRestToTheRunTest",
    "theMarkStaysWhenTheListIsTakenTest",
    "aRunTakesTheListBeforeTheMarkTest",
    "anUnwindingRunDropsTheRestAndNextRunTakesNewerOnesTest",
    "anUnwindingRunDropsTheRestWhenClosedTest",
  ] {
    let driver = ListDriver { reached: Arc::clone(&in_the_runs), ..ListDriver::default() };
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config_for(run)), driver)
      } else {
        run_test(driver, config_for(run))
      }
    }
    .unwrap_or_else(|err| panic!("{run}: {err:#}"));
  }
  assert!(
    in_the_runs.dropped_on_unwind.load(Ordering::Relaxed) > 0,
    "no run unwound with remaining taken messages to drop"
  );
  let driver = ListDriver::default();
  let reached = Arc::clone(&driver.reached);
  run_mbt("system_message_list_mbt", SPEC, Some(MAIN), SEED, SAMPLES, STEPS, driver);
  if env::var("QUINT_SEED").is_err() {
    assert!(reached.relinked.load(Ordering::Relaxed) > 0, "no trace changed the front under a sender");
    assert!(reached.refused.load(Ordering::Relaxed) > 0, "no trace closed the list under a sender");
    assert!(reached.run_again.load(Ordering::Relaxed) > 0, "no trace ran the mailbox twice");
  }
}

type Mutant = TraceMutant<'static, ListState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// mailbox must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_message_list_mbt_rejects_each_mutant() {
  let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
  let controls = [
    (
      mutant("enterAfterTheMarkTest", "pure val replayMode = EnterAfterTheMark", |model, rust| {
        model.phase.iter().any(|(sender, phase)| *phase == Phase::Pushed && rust.phase[sender] == Phase::Refused)
      }),
      "Publish",
    ),
    (
      mutant("ignoreAChangedFrontTest", "pure val replayMode = IgnoreAChangedFront", |model, rust| {
        model.phase.iter().any(|(sender, phase)| *phase == Phase::Pushed && rust.phase[sender] == Phase::Linked)
      }),
      "Publish",
    ),
    (
      mutant("lookPastTheListTest", "pure val replayMode = LookPastTheList", |model, rust| {
        (model.run, rust.run) == (RunStep::NoRun, RunStep::Waits) && !model.scheduled && rust.scheduled
      }),
      "Look",
    ),
    (
      mutant("eraseTheMarkTest", "pure val replayMode = EraseTheMark", |model, rust| {
        (model.front, rust.front) == (NO_MESSAGE, MARK)
      }),
      "Take",
    ),
    (
      mutant("latestFirstTest", "pure val replayMode = LatestFirst", |model, rust| {
        model.batch != rust.batch && model.batch.len() == rust.batch.len()
      }),
      "Take",
    ),
    (
      mutant("loseTheRestOnCloseTest", "pure val replayMode = LoseTheRestOnClose", |model, rust| {
        model.dead_letters.len() < rust.dead_letters.len() && rust.dead_letters.ends_with(&model.dead_letters)
      }),
      "RouteRest",
    ),
    (
      mutant("keepTheRestOnUnwindTest", "pure val replayMode = KeepTheRestOnUnwind", |model, rust| {
        !model.batch.is_empty() && rust.batch.is_empty() && model.dropped.len() < rust.dropped.len()
      }),
      "Handle",
    ),
  ];
  assert_all_rejected(controls.iter().map(|(control, at)| {
    rejected_as_named(control.name, ListDriver::default(), Some(*at), control.differs, |driver| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config_for(control.name)), driver)
      } else {
        run_test(driver, config_for(control.name))
      }
    })
  }));
  let mutants: Vec<Mutant> = controls.into_iter().map(|(mutant, _)| mutant).collect();
  assert_rejects_mutants_with_main_and_start(
    "system_message_list",
    SPEC,
    Some(MAIN),
    (SEED, MUTANT_SAMPLES, STEPS),
    &mutants,
    |step| step.action_taken() == "Init",
    ListDriver::default,
  );
}
