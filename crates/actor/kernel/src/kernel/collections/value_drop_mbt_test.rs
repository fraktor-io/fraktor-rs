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

//! Replays the walks of `specs/boundary/collection_value_drop_boundary.qnt` on the real collections
//! of the kernel (#4089).
//!
//! Every value in them panics as it is dropped. After each step the driver compares what the owner
//! can see: the items, the number of values that are still alive, and the panics that met each
//! other, reached the caller, or took the place of a panic of the owner.

mod brittle_test;
mod subjects_test;

use alloc::{
  boxed::Box,
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;
use std::{collections::BTreeSet, io};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use self::subjects_test::{let_go, subject, Kind, Phase, Put, Removal, Subject};
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::tests::{assert_all_rejected, pick_enum, pick_value, rejected_as_named, resolve_seed};
pub(crate) use brittle_test::{Brittle, OwnPanic, Values};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/collection_value_drop_boundary.qnt";
const MAIN: &str = "collection_value_drop_boundary";
const SEED: &str = "0x4089";
/// Long walks through all calls, and short ones to the end of a collection with two items and to a
/// removal from one with three. They are enough for every collection to let go of several values in
/// every way that it knows.
const WALKS: [(&str, (usize, usize)); 3] = [("walk", (200, 7)), ("walkToEnd", (150, 3)), ("walkToRemoval", (250, 4))];
/// Enough walks for every collection to take the broken step.
const WALKS_OF_MUTANT: (usize, usize) = (150, 3);

/// What the owner of the collection sees. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  held: BTreeSet<u8>,
  given: BTreeSet<u8>,
  alive: usize,
  met: usize,
  caller_panics: usize,
  lost_panics: usize,
}

/// The steps that the walks have taken, each with its collection and with how many values went.
type Taken = BTreeSet<String>;

/// One collection, and what it has shown.
struct DropDriver {
  kind: Kind,
  subject: Option<Box<dyn Subject>>,
  values: Values,
  phase: Phase,
  given: BTreeSet<u8>,
  caller_panics: usize,
  lost_panics: usize,
  taken: Rc<RefCell<Taken>>,
}

impl DropDriver {
  fn new(kind: Kind, taken: Rc<RefCell<Taken>>) -> Self {
    Self {
      kind,
      subject: Some(subject(kind)),
      values: Values::default(),
      phase: Phase::Open,
      given: BTreeSet::new(),
      caller_panics: 0,
      lost_panics: 0,
      taken,
    }
  }

  /// Runs `body` as the owner of the collection, which panics itself when `end` says so, and notes
  /// each panic that comes back.
  fn called<R>(&mut self, end: Phase, body: impl FnOnce(&mut Option<Box<dyn Subject>>, &Values) -> R) -> Option<R> {
    let unwinds = end == Phase::Unwound;
    let (subject, values) = (&mut self.subject, &self.values);
    let outcome = catch_unwind(|| body(subject, values));
    let is_own = outcome.as_ref().is_err_and(|payload| payload.is::<OwnPanic>());
    self.caller_panics += usize::from(outcome.is_err() && !is_own);
    self.lost_panics += usize::from(unwinds && !is_own);
    outcome.ok()
  }

  /// Runs `body` on the collection, which stays.
  fn on_subject<R>(&mut self, end: Phase, body: impl FnOnce(&mut dyn Subject, &Values) -> R) -> Option<R> {
    self.called(end, |subject, values| body(&mut **subject.as_mut().expect("the collection is there"), values))
  }

  fn put(&mut self, put: Put, number: u8) {
    self.on_subject(Phase::Open, |subject, values| match put {
      | Put::Fresh => subject.put(number, values),
      | Put::Again => subject.put_again(number, values),
      | Put::Another => subject.put_another(number, values),
    });
  }

  fn remove(&mut self, removal: Removal, number: u8) {
    self.on_subject(Phase::Open, |subject, values| subject.remove(removal, number, values));
  }

  fn take_all(&mut self) {
    let taken = self.on_subject(Phase::Open, |subject, values| subject.take_all(values));
    self.given = taken.into_iter().flatten().map(Brittle::into_number).collect();
  }

  fn end(&mut self, end: Phase) {
    self.called(end, |subject, values| let_go(subject.take(), end, values));
    self.phase = end;
  }

  /// Takes the step, and returns what the model has picked for it.
  fn act(&mut self, step: &dyn StepView) -> Result<String> {
    self.given.clear();
    let number = || pick_value::<u8>(step, "number");
    Ok(match step.action_taken() {
      | "fill" | "fillAll" => {
        self.put(Put::Fresh, number()?);
        String::new()
      },
      | "putAny" | "mutantPutPanicEscapes" => {
        let put = pick_enum(step, "entry")?;
        self.put(put, number()?);
        format!(" {put:?}")
      },
      | "remove"
      | "removeFull"
      | "mutantRemovalPanicEscapes"
      | "mutantRemovalLeavesRest"
      | "mutantRemovalPanicsMeet" => {
        let removal = pick_enum(step, "removal")?;
        self.remove(removal, number()?);
        format!(" {removal:?}")
      },
      | "takeAll" | "mutantTakeLeavesCopies" | "mutantTakePanicEscapes" => {
        self.take_all();
        String::new()
      },
      | "visit" | "mutantVisitPanicEscapes" => {
        self.on_subject(Phase::Open, |subject, values| subject.visit(values));
        String::new()
      },
      | "passCopy" | "mutantCopyLeavesRest" => {
        let end = pick_enum(step, "end")?;
        self.on_subject(end, |subject, values| subject.pass_copy(end, values));
        format!(" {end:?}")
      },
      | "finishFull" | "mutantEndLeavesRest" => {
        let end = pick_enum(step, "end")?;
        self.end(end);
        format!(" {end:?}")
      },
      | "mutantEndPanicsMeet" => {
        self.end(Phase::Unused);
        String::new()
      },
      | "mutantEndHidesOwnPanic" => {
        self.end(Phase::Unwound);
        String::new()
      },
      | "rest" => String::new(),
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    })
  }
}

/// A walk may end with a collection that still holds its items.
impl Drop for DropDriver {
  fn drop(&mut self) {
    self.values.end_the_walk();
  }
}

impl State<DropDriver> for Seen {
  fn from_driver(driver: &DropDriver) -> Result<Self> {
    Ok(Self {
      phase: driver.phase,
      held: driver.subject.as_ref().map(|subject| subject.held(&driver.values)).unwrap_or_default(),
      given: driver.given.clone(),
      alive: driver.values.alive(),
      met: driver.values.met(),
      caller_panics: driver.caller_panics,
      lost_panics: driver.lost_panics,
    })
  }
}

impl ReplayDriver for DropDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      *self = Self::new(pick_enum(step, "kind")?, Rc::clone(&self.taken));
      return Ok(());
    }
    let before = self.values.alive();
    let picked = self.act(step)?;
    let gone = if before > self.values.alive() + 1 { ": several" } else { "" };
    self.taken.borrow_mut().insert(format!("{} {:?}{picked}{gone}", step.action_taken(), self.kind));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DropDriver {
  type State = Seen;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay<D>(mode: ReplayMode, step: &str, (samples, steps): (usize, usize), driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: resolve_seed(SEED),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

/// A step for each of `kinds`, which are names with a space between them.
fn steps(action: &str, kinds: &str, picks: &[&str]) -> Taken {
  kinds.split(' ').flat_map(|kind| picks.iter().map(move |pick| format!("{action} {kind}{pick}"))).collect()
}

const ALL: &str =
  "PriorityQueue DequeQueue LinkedList Recency Frequency Segmented Buffer BufferMap KeyIndex MultiMap Wildcard";
/// The collections that end with what they hold.
const END_FULL: &str =
  "PriorityQueue LinkedList Recency Frequency Segmented Buffer BufferMap KeyIndex MultiMap Wildcard";
const QUEUES: &str = "PriorityQueue DequeQueue";
/// The collections with several values for an item, of which a removal takes one.
const SEVERAL_FOR_ONE: &str = "Recency Frequency Buffer BufferMap KeyIndex MultiMap";
const TAKE_AGAIN: &str = "Recency Frequency Segmented BufferMap KeyIndex MultiMap Wildcard";
const COPIES: &str = "PriorityQueue DequeQueue Buffer BufferMap MultiMap";
const VISITS: &str = "KeyIndex MultiMap Wildcard";

/// What the walks of the model have to do with the collections, at the least.
fn every_way_out() -> Taken {
  [
    steps("putAny", ALL, &[" Fresh"]),
    steps("putAny", TAKE_AGAIN, &[" Again"]),
    steps("putAny", "BufferMap", &[" Another"]),
    steps("removeFull", QUEUES, &[" OneItem", " AllButOne: several", " Everything: several"]),
    steps("removeFull", SEVERAL_FOR_ONE, &[" OneItem: several"]),
    steps("removeFull", "Buffer", &[" TheHead: several", " AllButOne: several", " Everything: several"]),
    steps("removeFull", "KeyIndex", &[" Everything: several"]),
    steps("takeAll", "PriorityQueue DequeQueue LinkedList Recency Frequency Segmented KeyIndex", &[": several"]),
    steps("visit", VISITS, &[""]),
    steps("passCopy", COPIES, &[" Unused", " Unwound"]),
    steps("finishFull", END_FULL, &[" Unused: several", " Unwound: several"]),
    steps("finishFull", "DequeQueue", &[" Unused", " Unwound"]),
  ]
  .into_iter()
  .flatten()
  .collect()
}

fn matches_the_model(mode: ReplayMode) {
  let taken = Rc::<RefCell<Taken>>::default();
  for (step, walks) in WALKS {
    let driver = DropDriver::new(Kind::Buffer, Rc::clone(&taken));
    replay(mode, step, walks, driver).unwrap_or_else(|error| panic!("{error:#}"));
  }
  let (taken, wanted) = (taken.borrow(), every_way_out());
  let missing: Vec<&String> = wanted.difference(&taken).collect();
  assert_eq!(missing, Vec::<&String>::new(), "no walk does this");
}

/// Whether the model and the collection differ in all of `fields`, and in no other field.
fn differ_in(model: &Seen, real: &Seen, fields: &[&str]) -> bool {
  let differing: Vec<&str> = [
    ("phase", model.phase != real.phase),
    ("held", model.held != real.held),
    ("given", model.given != real.given),
    ("alive", model.alive != real.alive),
    ("met", model.met != real.met),
    ("callerPanics", model.caller_panics != real.caller_panics),
    ("lostPanics", model.lost_panics != real.lost_panics),
  ]
  .into_iter()
  .filter_map(|(field, differs)| differs.then_some(field))
  .collect();
  differing == fields
}

/// The values of the model that stay stay in no collection.
fn values_stay(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["alive"]) && model.alive > real.alive
}

/// The panics of the model that meet meet in no collection.
fn panics_meet(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["met"]) && (model.met, real.met) == (1, 0)
}

/// The panic of the model that reaches the caller leaves no collection.
fn panic_escapes(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["callerPanics"]) && (model.caller_panics, real.caller_panics) == (1, 0)
}

fn own_panic_is_hidden(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["callerPanics", "lostPanics"]) && (model.lost_panics, real.lost_panics) == (1, 0)
}

/// The caller of the model gets a panic, and the one of the collection gets the items.
fn items_are_lost(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["given", "callerPanics"]) && model.given.is_empty() && real.caller_panics == 0
}

/// A broken model, where its walks leave the collections, and the steps that do so.
type Mutant = (&'static str, fn(&Seen, &Seen) -> bool, Taken);

/// The removals that take several values while there are two items.
fn removals_of_several(action: &str) -> Taken {
  let mut removals = steps(action, SEVERAL_FOR_ONE, &[" OneItem"]);
  removals.extend(steps(action, "PriorityQueue DequeQueue Buffer KeyIndex", &[" Everything"]));
  removals.extend(steps(action, "Buffer", &[" TheHead", " AllButOne"]));
  removals
}

fn mutants() -> Vec<Mutant> {
  let mut removals = removals_of_several("mutantRemovalPanicEscapes");
  removals.extend(steps("mutantRemovalPanicEscapes", QUEUES, &[" OneItem", " AllButOne"]));
  let mut puts = steps("mutantPutPanicEscapes", TAKE_AGAIN, &[" Again"]);
  puts.extend(steps("mutantPutPanicEscapes", "BufferMap", &[" Another"]));
  let hands_out = "PriorityQueue DequeQueue LinkedList Recency Frequency Segmented KeyIndex";
  let ends = [" Unused", " Unwound"];
  [
    ("EndLeavesRest", values_stay as fn(&Seen, &Seen) -> bool, steps("mutantEndLeavesRest", END_FULL, &ends)),
    ("EndPanicsMeet", panics_meet, steps("mutantEndPanicsMeet", END_FULL, &[""])),
    ("EndHidesOwnPanic", own_panic_is_hidden, steps("mutantEndHidesOwnPanic", END_FULL, &[""])),
    ("PutPanicEscapes", panic_escapes, puts),
    ("RemovalPanicEscapes", panic_escapes, removals),
    ("RemovalLeavesRest", values_stay, removals_of_several("mutantRemovalLeavesRest")),
    ("RemovalPanicsMeet", panics_meet, removals_of_several("mutantRemovalPanicsMeet")),
    ("TakeLeavesCopies", values_stay, steps("mutantTakeLeavesCopies", "Recency Frequency Segmented KeyIndex", &[""])),
    ("TakePanicEscapes", items_are_lost, steps("mutantTakePanicEscapes", hands_out, &[""])),
    ("VisitPanicEscapes", panic_escapes, steps("mutantVisitPanicEscapes", VISITS, &[""])),
    ("CopyLeavesRest", values_stay, steps("mutantCopyLeavesRest", COPIES, &ends)),
  ]
  .into()
}

/// Each negative control breaks one rule in one kind of step. The walks leave every collection that
/// knows this step right there, in the fields that the rule is about.
fn rejects_each_mutant(mode: ReplayMode) {
  assert_all_rejected(mutants().into_iter().map(|(mutant, differs, wanted)| {
    let (walks, action) = (format!("mutantStep{mutant}"), format!("mutant{mutant}"));
    let taken = Rc::<RefCell<Taken>>::default();
    let driver = DropDriver::new(Kind::Buffer, Rc::clone(&taken));
    rejected_as_named(&walks, driver, Some(&action), differs, |driver| replay(mode, &walks, WALKS_OF_MUTANT, driver))?;
    let broken = taken.borrow().iter().filter_map(|step| step.split(':').next()).map(String::from).collect::<Taken>();
    let missing: Vec<&String> = wanted.difference(&broken).collect();
    missing.is_empty().then_some(()).ok_or_else(|| format!("{walks}: no walk takes {missing:?}"))
  }));
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn collection_value_drop_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn collection_value_drop_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
fn collection_value_drop_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn collection_value_drop_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}
