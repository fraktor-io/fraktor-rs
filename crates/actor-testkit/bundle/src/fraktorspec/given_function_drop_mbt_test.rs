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

//! Replays `specs/boundary/classic_testkit_closure_drop_boundary.qnt` on a real `FraktorSpec` and a real
//! `TestProbe` (#4178).
//!
//! Each step gives a function that owns a value to one call. Two panics at once would end this process,
//! so a call without a guard fails the replay with `SIGABRT`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::given_function_drop_test::{
  failure_of, text_of_panic, Call, Ending, Flaw, Kits, Owned, DROP_PANIC, FUNCTION_PANIC,
};
use crate::tests::{assert_rejected_at, pick};

const SPEC: &str = "specs/boundary/classic_testkit_closure_drop_boundary.qnt";
const MAIN: &str = "classic_testkit_closure_drop_boundary";
const SEED: &str = "0x4178";

/// The action that the walks take, their number, and their length.
type Walks = (&'static str, usize, usize);

/// Enough walks for every call to end in every way that it can.
const WALKS: Walks = ("step", 60, 12);
/// Walks of the calls that return.
const WALKS_THAT_HOLD: Walks = ("stepHold", 60, 1);

/// What the test hears. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Told {
  Nothing,
  KitFailure,
  FunctionPanic,
  Value,
  DropPanic,
}

/// What a call has shown outside. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  is_over: bool,
  told: Told,
  dropped: usize,
  goes_on: bool,
}

/// What no call has shown yet.
const UNTOLD: Shown = Shown { is_over: false, told: Told::Nothing, dropped: 0, goes_on: false };

/// The calls that a replay has made: how each ended, and whether the drop of its function panicked.
type Made = BTreeSet<(Call, Ending, bool)>;

struct KitDriver {
  kits: Kits,
  flaw: Flaw,
  shown: Shown,
  made: Rc<RefCell<Made>>,
}

impl KitDriver {
  fn new(flaw: Flaw) -> Self {
    Self { kits: Kits::new(), flaw, shown: UNTOLD, made: Rc::default() }
  }

  fn make(&mut self, call: Call, ending: Ending, drop_panics: bool) -> QuintResult {
    let drops = Arc::new(AtomicUsize::new(0));
    let heard = self.kits.end(call, ending, Owned::new(drop_panics, &drops), self.flaw);
    let told = match heard {
      | Ok(()) => Told::Value,
      | Err(text) if text == DROP_PANIC => Told::DropPanic,
      | Err(text) if text == FUNCTION_PANIC => Told::FunctionPanic,
      | Err(text) if text.starts_with(failure_of(call)) => Told::KitFailure,
      | Err(text) => return Err(io::Error::other(format!("{call:?} fails with `{text}`")).into()),
    };
    let goes_on = text_of_panic(|| self.kits.go_on()).is_ok();
    self.shown = Shown { is_over: true, told, dropped: drops.load(Ordering::SeqCst), goes_on };
    self.made.borrow_mut().insert((call, ending, drop_panics));
    Ok(())
  }
}

impl ReplayDriver for KitDriver {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // How the call ends, and what the drop does where the action leaves no choice.
    let (ending, drop_panics) = match step.action_taken() {
      | "init" => {
        (self.kits, self.shown) = (Kits::new(), UNTOLD);
        return Ok(());
      },
      | "giveUp" | "mutantFunctionStays" => (Ending::GivesUp, None),
      | "passOn" | "mutantPanicIsLost" => (Ending::Panics, None),
      | "stepHold" => (Ending::Holds, None),
      | "mutantPanicsMeet" | "mutantDropHidesFailure" => (Ending::GivesUp, Some(true)),
      | "mutantDropFailsReturn" => (Ending::Holds, Some(true)),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    let drop_panics = drop_panics.map_or_else(|| pick(step, "dropPanics"), Ok)?;
    self.make(pick(step, "call")?, ending, drop_panics)
  }

  fn observe_state(&self) -> QuintResult<Shown> {
    State::from_driver(self)
  }
}

impl State<KitDriver> for Shown {
  fn from_driver(driver: &KitDriver) -> QuintResult<Self> {
    Ok(driver.shown)
  }
}

impl Driver for KitDriver {
  type State = Shown;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay<D>(mode: ReplayMode, (step, samples, steps): Walks, driver: D) -> QuintResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
}

/// Every way in which a call can end.
fn every_end() -> Made {
  let passing_on = [Call::AwaitCond, Call::FishForMessage, Call::FishForSpecificMessage];
  let asserting = [Call::AwaitAssert, Call::Eventually];
  let blocks = [Call::Within, Call::ExpectMsgPf, Call::Intercept];
  let gives_up = [&passing_on[..], &asserting, &blocks].concat();
  let panics = [&passing_on[..], &[Call::ReceiveWhile]].concat();
  let holds = [&passing_on[..], &asserting, &[Call::ReceiveWhile]].concat();
  let ends = [(Ending::GivesUp, gives_up), (Ending::Panics, panics), (Ending::Holds, holds)];
  let calls = ends.into_iter().flat_map(|(ending, calls)| calls.into_iter().map(move |call| (call, ending)));
  calls.flat_map(|(call, ending)| [false, true].map(|drop_panics| (call, ending, drop_panics))).collect()
}

fn matches_the_model(mode: ReplayMode) {
  let driver = KitDriver::new(Flaw::None);
  let made = Rc::clone(&driver.made);
  replay(mode, WALKS, driver).unwrap_or_else(|error| panic!("the test kit leaves the model: {error:#}"));
  assert_eq!(*made.borrow(), every_end(), "the walks end every call in every way");
}

/// Returns whether the two differ only in what `repair` changes in the model.
fn differs_only(model: &Shown, kit: &Shown, repair: impl FnOnce(&mut Shown)) -> bool {
  let mut repaired = *model;
  repair(&mut repaired);
  model != kit && repaired == *kit
}

/// A broken model, and whether a state of it differs from the one of the test kit as it should.
type Mutant = (&'static str, fn(&Shown, &Shown) -> bool);

const MUTANTS: [Mutant; 5] = [
  ("mutantPanicsMeet", |model, kit| {
    (model.told, model.goes_on) == (Told::Nothing, false)
      && differs_only(model, kit, |shown| (shown.told, shown.goes_on) = (kit.told, true))
  }),
  ("mutantDropHidesFailure", |model, kit| {
    model.told == Told::DropPanic
      && matches!(kit.told, Told::KitFailure | Told::FunctionPanic)
      && differs_only(model, kit, |shown| shown.told = kit.told)
  }),
  ("mutantDropFailsReturn", |model, kit| {
    model.told == Told::DropPanic && differs_only(model, kit, |shown| shown.told = Told::Value)
  }),
  ("mutantFunctionStays", |model, kit| model.dropped == 0 && differs_only(model, kit, |shown| shown.dropped = 1)),
  ("mutantPanicIsLost", |model, kit| {
    model.told == Told::Value && differs_only(model, kit, |shown| shown.told = Told::FunctionPanic)
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (action, differs) in MUTANTS {
    assert_rejected_at(action, KitDriver::new(Flaw::None), &[action], differs, |driver| {
      replay(mode, (action, 60, 1), driver)
    });
  }
}

/// The correct model rejects a test kit that leaks the function, and one that lets the panic of its drop
/// out of a call that returns. A call that fails without a guard would end this process.
fn rejects_each_broken_kit(mode: ReplayMode) {
  let ends = ["giveUp", "passOn", "stepHold"];
  let leaks = |model: &Shown, kit: &Shown| differs_only(model, kit, |shown| shown.dropped = 0);
  assert_rejected_at("a kit that leaks", KitDriver::new(Flaw::Leaks), &ends, leaks, |driver| {
    replay(mode, WALKS, driver)
  });
  let fails = |model: &Shown, kit: &Shown| differs_only(model, kit, |shown| shown.told = Told::DropPanic);
  assert_rejected_at("a kit without a guard", KitDriver::new(Flaw::Unguarded), &["stepHold"], fails, |driver| {
    replay(mode, WALKS_THAT_HOLD, driver)
  });
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn given_function_drop_matches_quint_spec() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn given_function_drop_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn given_function_drop_rejects_each_broken_kit() {
  rejects_each_broken_kit(mode_of_the_run());
}

#[test]
fn given_function_drop_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn given_function_drop_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
fn a_broken_kit_leaves_the_cached_walks() {
  rejects_each_broken_kit(ReplayMode::Cache);
}
