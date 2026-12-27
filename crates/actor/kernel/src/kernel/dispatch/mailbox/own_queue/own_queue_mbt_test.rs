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

//! Replays the walks of `specs/impl/own_queue_impl.qnt` on a real mailbox with a queue of
//! its own via `quint-connect` (#2416).
//!
//! The driver takes the run's part of the actor out of the mailbox, and goes through a
//! dequeue in the steps that `OwnConsumer::dequeue` is made of. So a look, a sender or a
//! close comes between any two of them. The mailbox lends, borrows and closes with its own
//! methods. After each step the driver compares who has the consumer, in which order the
//! envelopes have left, how often each ended, what the look has found, and what the queue
//! answers to whoever counts or looks.

use alloc::{boxed::Box, collections::BTreeMap, format, string::String, vec::Vec};
use core::result::Result as StdResult;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::super::own_consumer::Source;
use super::super::super::{MailboxQueue, Seat};
use super::{close, envelope, nothing, number, numbers, Actor, Fixture, OwnConsumer, OwnQueue};
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_all_rejected, pick_i64, rejected_as_named, resolve_seed};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/own_queue_impl.qnt";
const SEED: &str = "0x2416";
const SAMPLES: usize = 100;
/// The walks for each mutant.
const MUTANT_SAMPLES: usize = 30;
const STEPS: usize = 25;
/// The envelope that the run may unstash.
const STASHED: u32 = 3;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Consumer {
  Parked,
  InRun,
  Lent,
  Gone,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Look {
  NobodyLooks,
  ListsWereEmpty,
  /// Only a mutant reads the length of the buffer first.
  HeldWasZero,
  SaidYes,
  SaidNo,
}

/// What a walk and the mailbox are compared by.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  consumer: Consumer,
  /// The envelopes in the order in which they went to the actor or to dead letters.
  left: Vec<i64>,
  /// How often each envelope ended, for those that did.
  ends: BTreeMap<i64, i64>,
  look: Look,
  count: i64,
  has_messages: bool,
  is_closed: bool,
}

impl<'de> Deserialize<'de> for Observed {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
    #[derive(Deserialize)]
    #[serde(tag = "tag")]
    enum Place {
      Unsent,
      Counted,
      Incoming,
      Front,
      Buffered,
      HandedOut,
      Drained,
      Refused,
      Lost,
    }
    #[derive(Deserialize)]
    struct ModelEnvelope {
      place: Place,
      exit: i64,
      ends: i64,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Held {
      length: i64,
      is_taking: bool,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Model {
      e1: ModelEnvelope,
      e2: ModelEnvelope,
      e3: ModelEnvelope,
      sent: i64,
      shown_moved: i64,
      held: Held,
      consumer: Consumer,
      look: Look,
      closed: bool,
    }
    #[derive(Deserialize)]
    struct Vars {
      state: Model,
    }
    let Vars { state: model } = Vars::deserialize(deserializer)?;
    let envelopes = [(1, &model.e1), (2, &model.e2), (3, &model.e3)];
    let is_listed = envelopes.iter().any(|(_, envelope)| matches!(envelope.place, Place::Incoming | Place::Front));
    let exits: BTreeMap<i64, i64> = envelopes
      .iter()
      .filter(|(_, envelope)| envelope.exit > 0)
      .map(|(name, envelope)| (envelope.exit, *name))
      .collect();
    let ended = envelopes.iter().filter(|(_, envelope)| envelope.ends > 0);
    Ok(Self {
      consumer: model.consumer,
      left: exits.into_values().collect(),
      ends: ended.map(|(name, envelope)| (*name, envelope.ends)).collect(),
      look: model.look,
      count: if model.closed { 0 } else { model.sent - model.shown_moved + model.held.length },
      has_messages: !model.closed && (is_listed || model.held.length > 0 || model.held.is_taking),
      is_closed: model.closed,
    })
  }
}

fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

struct Walk {
  fixture: Fixture,
  /// The actor and the consumer while a run has them.
  seat: Option<Box<Seat<Actor>>>,
  /// The list that the consumer has announced.
  source: Option<Source>,
  counted: Vec<u32>,
  left: Vec<u32>,
  refused: Vec<u32>,
  look: Look,
}

impl Walk {
  fn new() -> Self {
    Self {
      fixture: Fixture::new(1, nothing, nothing),
      seat: None,
      source: None,
      counted: Vec::new(),
      left: Vec::new(),
      refused: Vec::new(),
      look: Look::NobodyLooks,
    }
  }

  fn queue(&self) -> &OwnQueue {
    let MailboxQueue::Own(own) = &self.fixture.mailbox.queue else { panic!("the mailbox has a queue of its own") };
    own
  }

  fn seat(&mut self) -> Result<&mut Seat<Actor>> {
    Ok(self.seat.as_deref_mut().ok_or_else(|| mismatch("no run has the actor".into()))?)
  }

  fn count_sent(&mut self, name: u32) {
    self.queue().shared.count_sent(1);
    self.counted.push(name);
  }

  // A sender that did not stop between its two steps makes both at once.
  fn push(&mut self, name: u32) {
    let outcome = match self.counted.iter().position(|counted| *counted == name) {
      | Some(place) => {
        self.counted.remove(place);
        self.queue().shared.push_counted(envelope(name))
      },
      | None => self.queue().enqueue(envelope(name)),
    };
    self.refused.extend(outcome.err().as_ref().map(number));
  }

  fn start_run(&mut self) -> Result {
    let AcquireCell::Acquired(seat) = self.fixture.mailbox.acquire_cell_for_run() else {
      return Err(mismatch("the actor is not in its slot".into()).into());
    };
    self.seat = Some(seat);
    Ok(())
  }

  fn announce(&mut self) -> Result {
    let source = self.seat()?.consumer_mut().and_then(|consumer| consumer.announce());
    self.source = Some(source.ok_or_else(|| mismatch("the real consumer has no list to take".into()))?);
    Ok(())
  }

  // The real consumer takes no list that it has not announced.
  fn take(&mut self) -> Result {
    if self.source.is_none() {
      self.announce()?;
    }
    let source = self.source.take().ok_or_else(|| mismatch("no list is announced".into()))?;
    self.consumer()?.take(source);
    Ok(())
  }

  fn consumer(&mut self) -> Result<&mut OwnConsumer> {
    Ok(self.seat()?.consumer_mut().ok_or_else(|| mismatch("the run has no consumer".into()))?)
  }

  fn close(&mut self) {
    self.left.extend(numbers(close(&self.fixture.mailbox)));
    self.collect_dead();
  }

  fn close_while_borrowed(&mut self) -> Result {
    let mailbox = &self.fixture.mailbox;
    let drained = mailbox.with_cell_in_slot(|_| numbers(close(mailbox)));
    self.left.extend(drained.ok_or_else(|| mismatch("the actor is not in its slot".into()))?);
    self.collect_dead();
    Ok(())
  }

  fn collect_dead(&mut self) {
    self.left.append(&mut self.fixture.dead.lock().unwrap());
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> Result {
    let name = || -> Result<u32> { Ok(u32::try_from(pick_i64(step, "e")?)?) };
    let mailbox = Arc::clone(&self.fixture.mailbox);
    match action {
      | "countSent" => self.count_sent(name()?),
      | "push" => self.push(name()?),
      | "mutantCountAfterThePush" => self.push(1),
      | "unstash" => {
        let refused = mailbox.enqueue_first(Vec::from([envelope(STASHED)])).err();
        self.refused.extend(refused.map(numbers).unwrap_or_default());
      },
      | "startRun" => self.start_run()?,
      | "endRun" | "mutantRunDropsItsRestAfterTheClose" => {
        mailbox.put_back_cell(self.seat.take().ok_or_else(|| mismatch("no run has the actor".into()))?);
        self.collect_dead();
      },
      | "announce" => self.announce()?,
      | "move" | "mutantTakeBeforeAnnounce" | "mutantSpliceBeforeAnnounce" => self.take()?,
      | "settle" => {
        let first = self.consumer()?.settle();
        self.left.extend(first.as_ref().map(number));
      },
      | "publishMoved" => self.consumer()?.publish_moved(),
      | "lend" => mailbox.lend_consumer(self.seat()?),
      | "takeBack" => mailbox.take_consumer_back(self.seat()?),
      | "close" | "mutantCloserDrainsABufferInFlight" | "mutantCloserSkipsTheLentConsumer" => self.close(),
      | "closeWhileBorrowed" | "mutantBorrowerDropsTheSeat" => self.close_while_borrowed()?,
      | "glance" | "mutantLookAtHeldFirst" => {
        self.look = if self.queue().shared.has_listed() { Look::SaidYes } else { Look::ListsWereEmpty };
      },
      | "lookAtHeld" => {
        self.look = if self.queue().shared.has_buffered() { Look::SaidYes } else { Look::SaidNo };
      },
      | other => return Err(mismatch(format!("unexpected action `{other}` of the own queue")).into()),
    }
    Ok(())
  }

  fn who_has_the_consumer(&self) -> Consumer {
    let mailbox = &self.fixture.mailbox;
    if self.seat.as_deref().is_some_and(|seat| seat.consumer.is_some()) {
      Consumer::InRun
    } else if mailbox.lent.has_cell() {
      Consumer::Lent
    } else if mailbox.has_cell() {
      Consumer::Parked
    } else {
      Consumer::Gone
    }
  }

  fn observed(&self) -> Result<Observed> {
    let mailbox = &self.fixture.mailbox;
    let mut ends = BTreeMap::new();
    for name in self.left.iter().chain(&self.refused) {
      *ends.entry(i64::from(*name)).or_default() += 1;
    }
    Ok(Observed {
      consumer: self.who_has_the_consumer(),
      left: self.left.iter().map(|name| i64::from(*name)).collect(),
      ends,
      look: self.look,
      count: i64::try_from(mailbox.number_of_messages())?,
      has_messages: mailbox.has_messages(),
      is_closed: mailbox.is_closed(),
    })
  }
}

#[derive(Default)]
struct OwnQueueDriver(Option<Walk>);

impl State<OwnQueueDriver> for Observed {
  fn from_driver(driver: &OwnQueueDriver) -> Result<Self> {
    driver.0.as_ref().ok_or_else(|| mismatch("no walk has started".into()))?.observed()
  }
}

impl ReplayDriver for OwnQueueDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "startAtRest" => self.0 = Some(Walk::new()),
      | "startInRun" => {
        let mut walk = Walk::new();
        for name in [1, 2] {
          walk.count_sent(name);
          walk.push(name);
        }
        walk.start_run()?;
        walk.take()?;
        self.0 = Some(walk);
      },
      | action => self.0.as_mut().ok_or_else(|| mismatch("no walk has started".into()))?.apply(action, step)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for OwnQueueDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay<D>(mode: ReplayMode, step: &str, samples: usize, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("own_queue_{step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("own_queue_impl".into()),
      init: Some("start".into()),
      step: Some(step.into()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: resolve_seed(SEED),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  replay(mode, "step", SAMPLES, OwnQueueDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// Whether the model, the first argument, and the mailbox part in the way that a mutant
/// names.
type Differs = fn(&Observed, &Observed) -> bool;

// Negative controls: each mutant breaks one rule, and the real mailbox leaves its walks at
// that very step, on what the rule decides.
fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &str, Differs); 8] = [
    // The envelopes are in the buffer, and nobody who looks can tell.
    ("mutantStepTakeBeforeAnnounce", "mutantTakeBeforeAnnounce", |model, real| {
      !model.has_messages && real.has_messages
    }),
    ("mutantStepSpliceBeforeAnnounce", "mutantSpliceBeforeAnnounce", |model, real| {
      !model.has_messages && real.has_messages && !real.left.contains(&i64::from(STASHED))
    }),
    ("mutantStepLookAtHeldFirst", "mutantLookAtHeldFirst", |model, real| {
      model.look != real.look && *model == Observed { look: model.look, ..real.clone() }
    }),
    // An envelope ends at the close although the run has it.
    ("mutantStepCloserDrainsABufferInFlight", "mutantCloserDrainsABufferInFlight", |model, real| {
      model.left == real.left
        && [1, 2, 3].iter().any(|name| model.ends.contains_key(name) && !real.ends.contains_key(name))
    }),
    // An envelope that never ends in the model is a dead letter of the mailbox.
    ("mutantStepRunDropsItsRestAfterTheClose", "mutantRunDropsItsRestAfterTheClose", |model, real| {
      model.left.len() < real.left.len() && real.left.starts_with(&model.left)
    }),
    ("mutantStepBorrowerDropsTheSeat", "mutantBorrowerDropsTheSeat", |model, real| {
      model.left.len() < real.left.len() && real.left.starts_with(&model.left)
    }),
    // Envelope 1 is on the queue, and the count of the model does not know it.
    ("mutantStepCountAfterThePush", "mutantCountAfterThePush", |model, real| {
      model.count + 1 == real.count && *model == Observed { count: model.count, ..real.clone() }
    }),
    // The mailbox drains the buffer that the run has lent it at the close.
    ("mutantStepCloserSkipsTheLentConsumer", "mutantCloserSkipsTheLentConsumer", |model, real| {
      (model.consumer, real.consumer) == (Consumer::Lent, Consumer::Gone) && model.left.len() < real.left.len()
    }),
  ];
  assert_all_rejected(mutants.into_iter().map(|(walks, action, differs)| {
    rejected_as_named(walks, OwnQueueDriver::default(), Some(action), differs, |driver| {
      replay(mode, walks, MUTANT_SAMPLES, driver)
    })
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn own_queue_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn own_queue_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}
