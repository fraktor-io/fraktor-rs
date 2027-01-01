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

//! Replays the walks of `specs/boundary/actor_mailbox_executor_drop_boundary.qnt` on the real owners in
//! which values of the user wait (#4089).
//!
//! Every value panics as it is dropped. After each step the driver compares how many values are still
//! alive, and the panics that met each other, reached the caller, or took the place of another panic.

use alloc::{
  boxed::Box,
  collections::BTreeSet,
  format,
  rc::Rc,
  string::{String, ToString},
  sync::Arc,
  vec::Vec,
};
use core::cell::RefCell;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::mailbox_executor_drop_test::owners_test::{owner, Owner, Place};
use crate::kernel::collections::value_drop_mbt_test::{Brittle, OwnPanic, Values};
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::tests::{assert_all_rejected, pick_enum, rejected_as_named, resolve_seed};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/actor_mailbox_executor_drop_boundary.qnt";
const MAIN: &str = "actor_mailbox_executor_drop_boundary";
const SEED: &str = "0x4089";
/// Enough walks for every owner to come to each of its ends with several values.
const WALKS: (usize, usize) = (300, 4);
/// Enough walks for every owner to take the broken step.
const WALKS_OF_MUTANT: (usize, usize) = (150, 4);

/// Whether the values still wait, or how their owner ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  Waiting,
  Unused,
  Unwound,
  BrokenOff,
}

/// What the owner sees. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  alive: usize,
  met: usize,
  caller_panics: usize,
  lost_panics: usize,
}

/// The last steps of the walks, each with its place.
type Taken = BTreeSet<String>;

/// One owner, and what it has shown.
struct DropDriver {
  place: Place,
  owner: Option<Box<dyn Owner<Brittle>>>,
  values: Values,
  phase: Phase,
  caller_panics: usize,
  lost_panics: usize,
  taken: Rc<RefCell<Taken>>,
}

impl DropDriver {
  fn new(place: Place, taken: Rc<RefCell<Taken>>) -> Self {
    let values = Values::default();
    let receiver = values.clone();
    let owner = Some(owner(place, Arc::new(move || receiver.owner_panics())));
    Self { place, owner, values, phase: Phase::Waiting, caller_panics: 0, lost_panics: 0, taken }
  }

  fn put(&mut self) {
    let values = (0..self.place.values_per_put()).map(|_| self.values.brittle(1)).collect();
    self.owner.as_mut().expect("the values wait").put(values);
  }

  /// Ends the owner as `end` says, and notes the panic that comes back.
  fn end(&mut self, end: Phase) {
    let (mut owner, values) = (self.owner.take().expect("the values wait"), &self.values);
    let outcome = catch_unwind(|| match end {
      | Phase::BrokenOff => owner.hand_on(),
      | _ => {
        owner.settle();
        let _owner = owner;
        if end == Phase::Unwound {
          values.owner_panics();
        }
      },
    });
    let is_own = outcome.as_ref().is_err_and(|payload| payload.is::<OwnPanic>());
    self.caller_panics += usize::from(outcome.is_err() && !is_own);
    self.lost_panics += usize::from(end != Phase::Unused && !is_own);
    self.phase = end;
  }

  /// Takes the step, and returns how the owner has ended in it, if it has.
  fn act(&mut self, step: &dyn StepView) -> Result<Option<Phase>> {
    let end = match step.action_taken() {
      | "comeIn" => {
        self.put();
        return Ok(None);
      },
      | "finishFull" | "mutantEndLeavesRest" => pick_enum(step, "end")?,
      | "mutantEndPanicsMeet" | "mutantEndPanicEscapes" => Phase::Unused,
      | "mutantEndHidesOwnPanic" => Phase::Unwound,
      | "breakOffFull" | "mutantBreakLeavesRest" | "mutantBreakPanicsMeet" => Phase::BrokenOff,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    };
    self.end(end);
    Ok(Some(end))
  }
}

/// A walk may end with an owner that still holds its values.
impl Drop for DropDriver {
  fn drop(&mut self) {
    self.values.end_the_walk();
  }
}

impl State<DropDriver> for Seen {
  fn from_driver(driver: &DropDriver) -> Result<Self> {
    Ok(Self {
      phase: driver.phase,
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
      *self = Self::new(pick_enum(step, "place")?, Rc::clone(&self.taken));
      return Ok(());
    }
    if let Some(end) = self.act(step)? {
      self.taken.borrow_mut().insert(format!("{:?} {end:?}", self.place));
    }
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

const ALL: &str = "Incoming Front Buffer Late Start Tasks Sends Stash Failures SystemStash Discarded Replies";
/// The owners that hand on their values in a loop that a panic ends.
const HANDS_ON: &str = "Late Start Sends";

/// Each of `places`, which are names with a space between them, at each of `ends`.
fn ends(places: &str, ends: &[Phase]) -> Taken {
  places.split(' ').flat_map(|place| ends.iter().map(move |end| format!("{place} {end:?}"))).collect()
}

fn missing(wanted: &Taken, taken: &RefCell<Taken>) -> Vec<String> {
  wanted.difference(&taken.borrow()).cloned().collect()
}

fn matches_the_model(mode: ReplayMode) {
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = DropDriver::new(Place::Incoming, Rc::clone(&taken));
  replay(mode, "walk", WALKS, driver).unwrap_or_else(|error| panic!("{error:#}"));
  let mut wanted = ends(ALL, &[Phase::Unused, Phase::Unwound]);
  wanted.extend(ends(HANDS_ON, &[Phase::BrokenOff]));
  assert_eq!(missing(&wanted, &taken), Vec::<String>::new(), "no walk does this");
}

/// Whether the model and the owner differ in all of `fields`, and in no other field.
fn differ_in(model: &Seen, real: &Seen, fields: &[&str]) -> bool {
  let differing: Vec<&str> = [
    ("phase", model.phase != real.phase),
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

/// The values of the model that stay stay with no owner.
fn values_stay(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["alive"]) && model.alive > real.alive
}

/// The panics of the model that meet meet in no owner.
fn panics_meet(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["met"]) && (model.met, real.met) == (1, 0)
}

/// The panic of the model that reaches the caller leaves no owner.
fn panic_escapes(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["callerPanics"]) && (model.caller_panics, real.caller_panics) == (1, 0)
}

fn own_panic_is_hidden(model: &Seen, real: &Seen) -> bool {
  differ_in(model, real, &["callerPanics", "lostPanics"]) && (model.lost_panics, real.lost_panics) == (1, 0)
}

/// A broken model, where its walks leave the owners, and the ends at which they do so.
type Mutant = (&'static str, fn(&Seen, &Seen) -> bool, Taken);

fn mutants() -> [Mutant; 6] {
  [
    ("EndLeavesRest", values_stay, ends(ALL, &[Phase::Unused, Phase::Unwound])),
    ("EndPanicsMeet", panics_meet, ends(ALL, &[Phase::Unused])),
    ("EndPanicEscapes", panic_escapes, ends(ALL, &[Phase::Unused])),
    ("EndHidesOwnPanic", own_panic_is_hidden, ends(ALL, &[Phase::Unwound])),
    ("BreakLeavesRest", values_stay, ends(HANDS_ON, &[Phase::BrokenOff])),
    ("BreakPanicsMeet", panics_meet, ends(HANDS_ON, &[Phase::BrokenOff])),
  ]
}

/// Each negative control breaks one rule in one kind of step. The walks leave every owner right
/// there, in the fields that the rule is about.
fn rejects_each_mutant(mode: ReplayMode) {
  assert_all_rejected(mutants().into_iter().map(|(mutant, differs, wanted)| {
    let (walks, action) = (format!("mutantStep{mutant}"), format!("mutant{mutant}"));
    let taken = Rc::<RefCell<Taken>>::default();
    let driver = DropDriver::new(Place::Incoming, Rc::clone(&taken));
    rejected_as_named(&walks, driver, Some(&action), differs, |driver| replay(mode, &walks, WALKS_OF_MUTANT, driver))?;
    let missing = missing(&wanted, &taken);
    missing.is_empty().then_some(()).ok_or_else(|| format!("{walks}: no walk takes {missing:?}"))
  }));
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_mailbox_executor_drop_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_mailbox_executor_drop_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
fn actor_mailbox_executor_drop_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn actor_mailbox_executor_drop_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}
