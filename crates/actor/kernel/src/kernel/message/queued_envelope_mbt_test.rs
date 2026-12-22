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

//! Model-based tests that replay `specs/queued_envelope.qnt` traces against
//! real messages and the real envelopes in them via `quint-connect` (#95).
//!
//! Each handle of the model is a real handle on one real message, with a
//! sender of its own. The real `QueuedEnvelope::new` looks at the count and
//! writes the envelope in one go. The replay calls it where the model looks,
//! so what the other handles do before the model writes comes after the real
//! write.
//!
//! After each step the driver compares where each handle is, whose envelope
//! lies in the message, and whether the payload is still alive.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use core::result;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::env;
use std::io;

use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{sender, waits_in_its_message, CountsItsDrop, QueuedEnvelope};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants_with_start, named_mbt_config, pick_i64, rejected_as_named, run_mbt,
  TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/queued_envelope.qnt";
const SEED: &str = "0x95";
const SAMPLES: usize = 1_000;
const STEPS: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
  Nowhere,
  Held,
  ForThePlace,
  ForABox,
  InThePlace,
  InABox,
}

impl Stage {
  fn of_the_model(stage: i64) -> Self {
    match stage {
      | 0 => Self::Nowhere,
      | 1 => Self::Held,
      | 2 => Self::ForThePlace,
      | 3 => Self::ForABox,
      | 4 => Self::InThePlace,
      | 5 => Self::InABox,
      | other => panic!("unexpected stage {other} of a handle"),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PlaceState {
  stages: BTreeMap<i64, Stage>,
  // Whose envelope lies in the message, or 0.
  place: i64,
  alive: bool,
}

impl<'de> Deserialize<'de> for PlaceState {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Spec {
      h1: i64,
      h2: i64,
      h3: i64,
      place: i64,
      alive: bool,
    }
    let spec = Spec::deserialize(deserializer)?;
    let stages = [(1, spec.h1), (2, spec.h2), (3, spec.h3)];
    Ok(Self {
      stages: stages.into_iter().map(|(handle, stage)| (handle, Stage::of_the_model(stage))).collect(),
      place: spec.place,
      alive: spec.alive,
    })
  }
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  /// An envelope in a message that had another one inside before.
  inside_again: AtomicUsize,
  /// A copy that was dropped between the look and the write of a sender.
  copy_dropped_on_the_way: AtomicUsize,
}

fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

struct PlaceDriver {
  reached: Arc<Reached>,
  /// Who sends each handle.
  senders: BTreeMap<i64, ActorRef>,
  held: BTreeMap<i64, Message>,
  /// Written already, while the model has only looked.
  on_the_way: BTreeMap<i64, QueuedEnvelope>,
  queued: BTreeMap<i64, QueuedEnvelope>,
  created: usize,
  dropped: Arc<AtomicUsize>,
  /// Whether an envelope has been in the message that lives now.
  used: bool,
}

impl Default for PlaceDriver {
  fn default() -> Self {
    Self {
      reached: Arc::default(),
      senders: (1..=3).map(|handle| (handle, sender())).collect(),
      held: BTreeMap::new(),
      on_the_way: BTreeMap::new(),
      queued: BTreeMap::new(),
      created: 0,
      dropped: Arc::default(),
      used: false,
    }
  }
}

fn taken_from<T>(handles: &mut BTreeMap<i64, T>, handle: i64, place: &str) -> Result<T> {
  Ok(handles.remove(&handle).ok_or_else(|| mismatch(format!("handle {handle} is not {place}")))?)
}

impl PlaceDriver {
  fn create(&mut self) {
    self.created += 1;
    self.used = false;
    self.held.insert(1, Message::new(CountsItsDrop(Arc::clone(&self.dropped), false)));
  }

  fn look(&mut self, handle: i64) -> Result {
    let message = taken_from(&mut self.held, handle, "held")?;
    let sender = self.senders[&handle].clone();
    let queued = QueuedEnvelope::new(Envelope::new(sender.clone(), message, sender));
    if waits_in_its_message(&queued) {
      if self.used {
        self.reached.inside_again.fetch_add(1, Ordering::Relaxed);
      }
      self.used = true;
    }
    self.on_the_way.insert(handle, queued);
    Ok(())
  }

  fn take(&mut self, handle: i64) -> Result {
    let (_, message, sender) = taken_from(&mut self.queued, handle, "queued")?.into_envelope().into_parts();
    if sender != self.senders[&handle] {
      return Err(mismatch(format!("handle {handle} came out with the envelope of another one")).into());
    }
    if message.downcast_ref::<CountsItsDrop>().is_none() {
      return Err(mismatch(format!("handle {handle} came out without its payload")).into());
    }
    self.held.insert(handle, message);
    Ok(())
  }

  fn stage(&self, handle: i64) -> Stage {
    if self.held.contains_key(&handle) {
      return Stage::Held;
    }
    if let Some(on_the_way) = self.on_the_way.get(&handle) {
      return if waits_in_its_message(on_the_way) { Stage::ForThePlace } else { Stage::ForABox };
    }
    match self.queued.get(&handle).map(waits_in_its_message) {
      | Some(true) => Stage::InThePlace,
      | Some(false) => Stage::InABox,
      | None => Stage::Nowhere,
    }
  }

  /// Reads in the message itself whose envelope is there.
  fn place(&self) -> Result<i64> {
    let Some(inside) = self.queued.values().find(|queued| waits_in_its_message(queued)) else { return Ok(0) };
    // SAFETY: The driver owns the node, and nobody else uses it here.
    let recipient = unsafe { inside.node.as_ref() }.envelope.recipient();
    let named = self.senders.iter().find(|(_, sender)| Some(*sender) == recipient).map(|(handle, _)| *handle);
    Ok(named.ok_or_else(|| mismatch("nobody sent the envelope in the message".into()))?)
  }
}

impl State<PlaceDriver> for PlaceState {
  fn from_driver(driver: &PlaceDriver) -> Result<Self> {
    Ok(Self {
      stages: (1..=3).map(|handle| (handle, driver.stage(handle))).collect(),
      place: driver.place()?,
      alive: driver.dropped.load(Ordering::Relaxed) < driver.created,
    })
  }
}

impl Driver for PlaceDriver {
  type State = PlaceState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
        self.create();
      },
      | "Create" => self.create(),
      | "Copy" => {
        let from = pick_i64(step, "from")?;
        let copy = self.held.get(&from).cloned().ok_or_else(|| mismatch(format!("handle {from} is not held")))?;
        self.held.insert(pick_i64(step, "into")?, copy);
      },
      | "Drop" => {
        drop(taken_from(&mut self.held, pick_i64(step, "h")?, "held")?);
        if !self.on_the_way.is_empty() {
          self.reached.copy_dropped_on_the_way.fetch_add(1, Ordering::Relaxed);
        }
      },
      | "Look" => self.look(pick_i64(step, "h")?)?,
      | "Write" => {
        let handle = pick_i64(step, "h")?;
        let queued = taken_from(&mut self.on_the_way, handle, "on its way")?;
        self.queued.insert(handle, queued);
      },
      | "Take" => self.take(pick_i64(step, "h")?)?,
      | "Discard" => drop(taken_from(&mut self.queued, pick_i64(step, "h")?, "queued")?),
      | other => return Err(mismatch(format!("unexpected action `{other}` of a queued envelope")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn queued_envelope_mbt() {
  for run in [
    "theSameMessageWaitsInsideAgainTest",
    "aCopyKeepsTheEnvelopeOutsideTest",
    "copiesWaitAtTheSameTimeTest",
    "aDroppedQueueFreesTheMessageInsideTest",
  ] {
    run_test(PlaceDriver::default(), named_mbt_config(SPEC, run, SEED)).unwrap_or_else(|err| panic!("{run}: {err:#}"));
  }
  let driver = PlaceDriver::default();
  let reached = Arc::clone(&driver.reached);
  run_mbt("queued_envelope_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
  if env::var("QUINT_SEED").is_err() {
    assert!(reached.inside_again.load(Ordering::Relaxed) > 0, "no trace used the place of a message again");
    let dropped = reached.copy_dropped_on_the_way.load(Ordering::Relaxed);
    assert!(dropped > 0, "no trace dropped a copy between the look and the write of a sender");
  }
}

type Mutant = TraceMutant<'static, PlaceState>;

fn some_handle(model: &PlaceState, rust: &PlaceState, stages: (Stage, Stage)) -> bool {
  model.stages.iter().any(|(handle, stage)| (*stage, rust.stages[handle]) == stages)
}

// Negative controls: each mutant breaks one rule of the model, and the real
// type must reject the mutant's traces on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn queued_envelope_mbt_rejects_each_mutant() {
  let mutant = |name, to, differs| Mutant { name, from: "pure val replayMode = Normal", to, differs };
  let controls = [
    (
      mutant("ignoreTheCountTest", "pure val replayMode = IgnoreTheCount", |model, rust| {
        some_handle(model, rust, (Stage::ForThePlace, Stage::ForABox))
      }),
      "Look",
    ),
    (
      mutant("countTheHeldOnlyTest", "pure val replayMode = CountTheHeldOnly", |model, rust| {
        some_handle(model, rust, (Stage::ForThePlace, Stage::ForABox))
          && !rust.stages.values().any(|s| *s == Stage::Held)
      }),
      "Look",
    ),
    (
      mutant("alwaysABoxTest", "pure val replayMode = AlwaysABox", |model, rust| {
        some_handle(model, rust, (Stage::ForABox, Stage::ForThePlace))
      }),
      "Look",
    ),
    (
      mutant("keepADroppedMessageTest", "pure val replayMode = KeepADroppedMessage", |model, rust| {
        (model.alive, rust.alive) == (true, false)
      }),
      "Discard",
    ),
  ];
  assert_all_rejected(controls.iter().map(|(control, at)| {
    rejected_as_named(control.name, PlaceDriver::default(), Some(*at), control.differs, |driver| {
      run_test(driver, named_mbt_config(SPEC, control.name, SEED))
    })
  }));
  assert_rejects_mutants_with_start(
    "queued_envelope",
    SPEC,
    (SEED, SAMPLES, STEPS),
    &controls.map(|(mutant, _)| mutant),
    |step| step.action_taken == "Init",
    PlaceDriver::default,
  );
}
