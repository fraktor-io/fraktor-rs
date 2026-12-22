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

//! Model-based tests that replay `specs/unbounded_queue.qnt` traces against
//! the real default queue via `quint-connect` (#95).
//!
//! A sender takes the two steps of a real push, `link` and `publish`, on the
//! queue's own list, and stops between them for as long as the trace says. So
//! does whoever looks at whether the queue holds an envelope, between the look
//! at the list and the one under the consumer's lock. A dequeue, a count and a
//! drain are the queue's own.
//!
//! The replay repeats addresses where the trace does. Each address of the
//! model is a real message, whose envelope waits inside it, and the replay
//! sends that message again when the model gives the address to another node.
//! A compare-and-set thus meets a new envelope at an address its sender has
//! seen before, on every run and with every allocator.
//!
//! After each step the driver compares the front and the front each sender on
//! its way is linked to, the phase of each sender, the consumer's buffer, what
//! was handed out and drained, what the look has found, and whether the queue
//! says it holds a message to whoever asks at once.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;
use core::ops::ControlFlow;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::env;
use std::io;

use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::super::{CLOSED, NONE};
use super::sender;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::message_queue::{MessageQueue, UnboundedQueue};
use crate::kernel::message::{Envelope, Message, QueuedEnvelope};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_with_start, named_mbt_config, pick_i64, rejected_as_named, run_mbt,
  TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/unbounded_queue.qnt";
const SEED: &str = "0x95";
const SAMPLES: usize = 3_000;
const STEPS: usize = 16;

// The model's front of an empty and of a closed list.
const NO_NODE: i64 = 0;
const CLOSED_FRONT: i64 = 4;

// The model's stages of an envelope that the driver tells apart by name.
const LINKED: i64 = 1;
const BUFFERED: i64 = 3;
const HANDED_OUT: i64 = 4;
const DRAINED: i64 = 5;
const REFUSED: i64 = 6;
// Only a mutant loses an envelope.
const LOST: i64 = 7;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
  Idle,
  Linked,
  Pushed,
  Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Look {
  NobodyLooks,
  FoundNoNode,
  SaidYes,
  SaidNo,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct QueueState {
  front: i64,
  phase: BTreeMap<i64, Phase>,
  // The front that each sender on its way is linked to.
  seen: BTreeMap<i64, i64>,
  outgoing: Vec<i64>,
  handed_out: Vec<i64>,
  drained: Vec<i64>,
  look: Look,
  has_messages: bool,
}

impl<'de> Deserialize<'de> for QueueState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Envelope {
      stage: i64,
      earlier: i64,
      place: i64,
    }
    #[derive(Deserialize)]
    struct Spec {
      front: i64,
      e1: Envelope,
      e2: Envelope,
      e3: Envelope,
      published: i64,
      gone: i64,
      look: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let envelopes = [(1, spec.e1), (2, spec.e2), (3, spec.e3)];
    let phase = |stage| match stage {
      | 0 => Phase::Idle,
      | LINKED => Phase::Linked,
      | 2..=DRAINED | LOST => Phase::Pushed,
      | REFUSED => Phase::Refused,
      | other => panic!("unexpected stage {other} of an envelope"),
    };
    let in_places = |stage| {
      let there = envelopes.iter().filter(|(_, envelope)| envelope.stage == stage);
      there.map(|(sender, envelope)| (envelope.place, *sender)).collect::<BTreeMap<_, _>>().into_values().collect()
    };
    Ok(Self {
      front: spec.front,
      phase: envelopes.iter().map(|(sender, envelope)| (*sender, phase(envelope.stage))).collect(),
      seen: envelopes.iter().filter(|(_, e)| e.stage == LINKED).map(|(sender, e)| (*sender, e.earlier)).collect(),
      outgoing: in_places(BUFFERED),
      handed_out: in_places(HANDED_OUT),
      drained: in_places(DRAINED),
      look: match spec.look {
        | 0 => Look::NobodyLooks,
        | 1 => Look::FoundNoNode,
        | 2 => Look::SaidYes,
        | 3 => Look::SaidNo,
        | other => panic!("unexpected look {other}"),
      },
      has_messages: spec.published > spec.gone,
    })
  }
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  /// A compare-and-set that failed, after which its sender tried again.
  relinked: AtomicUsize,
  /// A compare-and-set that succeeded against a node that was not the one its
  /// sender had seen at that address.
  reused: AtomicUsize,
  refused: AtomicUsize,
  /// A look that found an envelope only in its second step.
  found_at_last: AtomicUsize,
}

fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

/// The address that a push of `node` puts at the front.
fn address_of(node: QueuedEnvelope) -> (usize, QueuedEnvelope) {
  let address = node.into_address();
  // SAFETY: `into_address` returned it just above.
  (address, unsafe { QueuedEnvelope::from_address(address) })
}

struct QueueDriver {
  reached: Arc<Reached>,
  queue: UnboundedQueue,
  /// The reference that each sender puts on its envelope.
  senders: BTreeMap<i64, ActorRef>,
  on_their_way: BTreeMap<i64, QueuedEnvelope>,
  phase: BTreeMap<i64, Phase>,
  /// The model's address of each sender's node, and the real address of each
  /// address of the model.
  node: BTreeMap<i64, i64>,
  real: BTreeMap<i64, usize>,
  /// The messages that wait for the next envelope at their address.
  finished: BTreeMap<i64, Message>,
  /// The front that each sender on its way is linked to, and the sender whose
  /// envelope was there.
  seen: BTreeMap<i64, (i64, Option<i64>)>,
  handed_out: Vec<i64>,
  drained: Vec<i64>,
  look: Look,
}

impl Default for QueueDriver {
  fn default() -> Self {
    Self {
      reached: Arc::default(),
      queue: UnboundedQueue::new(&SpinLockFactory),
      senders: (1..=3).map(|name| (name, sender())).collect(),
      on_their_way: BTreeMap::new(),
      phase: (1..=3).map(|sender| (sender, Phase::Idle)).collect(),
      node: BTreeMap::new(),
      real: BTreeMap::new(),
      finished: BTreeMap::new(),
      seen: BTreeMap::new(),
      handed_out: Vec::new(),
      drained: Vec::new(),
      look: Look::NobodyLooks,
    }
  }
}

impl QueueDriver {
  /// The model's name for a real front.
  fn front_of(&self, real: usize) -> Result<i64> {
    match real {
      | NONE => Ok(NO_NODE),
      | CLOSED => Ok(CLOSED_FRONT),
      | real => {
        let named = self.real.iter().find(|(_, address)| **address == real).map(|(name, _)| *name);
        Ok(named.ok_or_else(|| mismatch(format!("no node of the model is at the front {real:#x}")))?)
      },
    }
  }

  fn front(&self) -> Result<i64> {
    self.front_of(self.queue.incoming.latest.load(portable_atomic::Ordering::Acquire))
  }

  /// The sender whose envelope is in the node at `front`.
  fn holder(&self, front: i64) -> Option<i64> {
    let holds = |(sender, node): &(&i64, &i64)| **node == front && self.phase[*sender] == Phase::Pushed;
    self.node.iter().find(holds).map(|(sender, _)| *sender)
  }

  fn name_of(&self, reference: &ActorRef) -> Result<i64> {
    let named = self.senders.iter().find(|(_, sender)| *sender == reference).map(|(name, _)| *name);
    Ok(named.ok_or_else(|| mismatch("nobody sent this envelope".into()))?)
  }

  fn link(&mut self, sender: i64, address: i64) -> Result {
    let message = self.finished.remove(&address).unwrap_or_else(|| Message::new(()));
    let envelope = Envelope::without_recipient(message, self.senders[&sender].clone());
    let (real, node) = address_of(QueuedEnvelope::new(envelope));
    if *self.real.entry(address).or_insert(real) != real {
      return Err(mismatch(format!("the message at address {address} put its envelope elsewhere")).into());
    }
    let node = self.queue.incoming.link(node);
    self.stays_on_its_way(sender, node)?;
    self.node.insert(sender, address);
    self.phase.insert(sender, Phase::Linked);
    Ok(())
  }

  /// Notes the front that `node` is linked to by its name in the model, which
  /// may give the address to another node before the sender goes on.
  fn stays_on_its_way(&mut self, sender: i64, node: QueuedEnvelope) -> Result {
    let front = self.front_of(node.link())?;
    self.seen.insert(sender, (front, self.holder(front)));
    self.on_their_way.insert(sender, node);
    Ok(())
  }

  fn publish(&mut self, sender: i64) -> Result {
    let node = self.on_their_way.remove(&sender).ok_or_else(|| mismatch(format!("sender {sender} has no node")))?;
    let (_, seen_holder) =
      self.seen.remove(&sender).ok_or_else(|| mismatch(format!("sender {sender} saw no front")))?;
    let front_holder = self.holder(self.front()?);
    match self.queue.incoming.publish(node) {
      | ControlFlow::Break(Ok(())) => {
        if seen_holder != front_holder {
          self.reached.reused.fetch_add(1, Ordering::Relaxed);
        }
        self.phase.insert(sender, Phase::Pushed);
      },
      | ControlFlow::Break(Err(refused)) => {
        let owner = self.finish(refused)?;
        if owner != sender {
          return Err(mismatch(format!("sender {sender} got the envelope of {owner} back")).into());
        }
        self.reached.refused.fetch_add(1, Ordering::Relaxed);
        self.phase.insert(sender, Phase::Refused);
      },
      | ControlFlow::Continue(node) => {
        self.reached.relinked.fetch_add(1, Ordering::Relaxed);
        self.stays_on_its_way(sender, node)?;
      },
    }
    Ok(())
  }

  /// Reads who sent `envelope` and keeps its message for the next envelope at
  /// its address.
  fn finish(&mut self, envelope: Envelope) -> Result<i64> {
    let (message, reference) = envelope.into_message();
    let sender = self.name_of(&reference)?;
    let address = self.node.remove(&sender).ok_or_else(|| mismatch(format!("sender {sender} has no address")))?;
    self.finished.insert(address, message);
    Ok(sender)
  }

  fn look_again(&mut self) {
    self.look = if self.queue.holds_envelope() {
      self.reached.found_at_last.fetch_add(1, Ordering::Relaxed);
      Look::SaidYes
    } else {
      Look::SaidNo
    };
  }

  /// Reads who sent the envelopes in the consumer's buffer by taking each out
  /// and putting it back into its message.
  fn outgoing(&self) -> Result<Vec<i64>> {
    self.queue.outgoing.with(|outgoing| {
      let envelopes: Vec<_> = mem::take(outgoing).into_iter().map(QueuedEnvelope::into_envelope).collect();
      let mut senders = Vec::new();
      for envelope in envelopes {
        let (message, reference) = envelope.into_message();
        senders.push(self.name_of(&reference));
        outgoing.push_back(QueuedEnvelope::new(Envelope::without_recipient(message, reference)));
      }
      senders.into_iter().collect()
    })
  }
}

impl State<QueueDriver> for QueueState {
  fn from_driver(driver: &QueueDriver) -> Result<Self> {
    Ok(Self {
      front: driver.front()?,
      phase: driver.phase.clone(),
      seen: driver.seen.iter().map(|(sender, (front, _))| (*sender, *front)).collect(),
      outgoing: driver.outgoing()?,
      handed_out: driver.handed_out.clone(),
      drained: driver.drained.clone(),
      look: driver.look,
      has_messages: driver.queue.has_messages(),
    })
  }
}

impl Driver for QueueDriver {
  type State = QueueState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "Link" => self.link(pick_i64(step, "s")?, pick_i64(step, "a")?)?,
      | "Publish" => self.publish(pick_i64(step, "s")?)?,
      | "Dequeue" => {
        let envelope = self.queue.dequeue().ok_or_else(|| mismatch("the real queue is empty".into()))?;
        let sender = self.finish(envelope)?;
        self.handed_out.push(sender);
      },
      | "Count" => {
        let counted = self.queue.number_of_messages();
        if counted != self.outgoing()?.len() {
          return Err(mismatch(format!("a count of {counted} left envelopes with the senders")).into());
        }
      },
      | "Drain" => {
        for envelope in self.queue.drain() {
          let sender = self.finish(envelope)?;
          self.drained.push(sender);
        }
      },
      | "Glance" => {
        self.look = if self.queue.incoming.holds_envelope() { Look::SaidYes } else { Look::FoundNoNode };
      },
      | "LookAgain" => self.look_again(),
      | other => return Err(mismatch(format!("unexpected action `{other}` of the unbounded queue")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unbounded_queue_mbt() {
  let in_the_runs = Arc::<Reached>::default();
  for run in [
    "aStoppedSenderHoldsUpNobodyTest",
    "aStoppedSenderIsRefusedAfterTheDrainTest",
    "aReusedAddressLeadsToTheNewNodeTest",
    "theDrainTakesTheBufferAndTheListTest",
    "aLookFindsWhatMovesMeanwhileTest",
  ] {
    let driver = QueueDriver { reached: Arc::clone(&in_the_runs), ..QueueDriver::default() };
    run_test(driver, named_mbt_config(SPEC, run, SEED)).unwrap_or_else(|err| panic!("{run}: {err:#}"));
  }
  // A random trace hardly ever gets this far before it drains the queue.
  let reused = in_the_runs.reused.load(Ordering::Relaxed);
  assert!(reused > 0, "no run gave a new node an address that a sender had seen");
  let driver = QueueDriver::default();
  let reached = Arc::clone(&driver.reached);
  run_mbt("unbounded_queue_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
  if env::var("QUINT_SEED").is_err() {
    assert!(reached.relinked.load(Ordering::Relaxed) > 0, "no trace changed the front under a sender");
    assert!(reached.refused.load(Ordering::Relaxed) > 0, "no trace drained the queue under a sender");
    assert!(reached.found_at_last.load(Ordering::Relaxed) > 0, "no trace moved an envelope under a look");
  }
}

type Mutant = TraceMutant<'static, QueueState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// queue must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unbounded_queue_mbt_rejects_each_mutant() {
  let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
  let controls = [
    (
      mutant("ignoreAChangedFrontTest", "pure val replayMode = IgnoreAChangedFront", |model, rust| {
        model.phase.iter().any(|(sender, phase)| *phase == Phase::Pushed && rust.phase[sender] == Phase::Linked)
      }),
      "Publish",
    ),
    (
      mutant("latestFirstTest", "pure val replayMode = LatestFirst", |model, rust| {
        model.handed_out != rust.handed_out || model.outgoing != rust.outgoing || model.drained != rust.drained
      }),
      "Dequeue",
    ),
    (
      mutant("drainTheBufferOnlyTest", "pure val replayMode = DrainTheBufferOnly", |model, rust| {
        model.drained.len() < rust.drained.len() && rust.drained.starts_with(&model.drained)
      }),
      "Drain",
    ),
    (
      mutant("leaveOpenTest", "pure val replayMode = LeaveOpen", |model, rust| {
        (model.front, rust.front) == (NO_NODE, CLOSED_FRONT)
      }),
      "Drain",
    ),
    (
      mutant("reopenOnTakeTest", "pure val replayMode = ReopenOnTake", |model, rust| {
        (model.front, rust.front) == (NO_NODE, CLOSED_FRONT)
      }),
      "Count",
    ),
    (
      mutant("lookAtTheListOnlyTest", "pure val replayMode = LookAtTheListOnly", |model, rust| {
        (model.look, rust.look) == (Look::SaidNo, Look::SaidYes) && !rust.outgoing.is_empty()
      }),
      "LookAgain",
    ),
    (
      mutant("lookAtTheBufferFirstTest", "pure val replayMode = LookAtTheBufferFirst", |model, rust| {
        model.look != rust.look && *model == QueueState { look: model.look, ..rust.clone() }
      }),
      "Glance",
    ),
  ];
  assert_all_rejected(controls.iter().map(|(control, at)| {
    rejected_as_named(control.name, QueueDriver::default(), Some(*at), control.differs, |driver| {
      run_test(driver, named_mbt_config(SPEC, control.name, SEED))
    })
  }));
  assert_rejects_mutants_with_start(
    "unbounded_queue",
    SPEC,
    (SEED, SAMPLES, STEPS),
    &controls.map(|(mutant, _)| mutant),
    |step| step.action_taken == "Init",
    QueueDriver::default,
  );
}
