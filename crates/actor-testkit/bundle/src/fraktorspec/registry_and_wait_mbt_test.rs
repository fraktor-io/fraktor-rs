// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `specs/boundary/classic_testkit_registry_and_wait_boundary.qnt` on a real `FraktorSpec` and a real
//! `EventSinkRegistry` (#4224).
//!
//! Two panics at once would end this process, so a declaration without a guard fails the replay with `SIGABRT`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::given_function_drop_test::{DROP_PANIC, FUNCTION_PANIC};
use super::registry_and_wait_test::{Kit, Layer, Trouble, REGISTRY_MISSING};
use crate::tests::{assert_rejected_at, pick};

const SPEC: &str = "specs/boundary/classic_testkit_registry_and_wait_boundary.qnt";
const MAIN: &str = "classic_testkit_registry_and_wait_boundary";
const SEED: &str = "0x4224";

/// The action that the walks take, their number, and their length.
type Walks = (&'static str, usize, usize);

/// Enough walks for every call to end in every way that it can.
const WALKS: Walks = ("step", 40, 12);

/// What the test hears. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Told {
  Nothing,
  Value,
  CodePanic,
  KitFailure,
  DropPanic,
}

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Assertion {
  NeverHolds,
  HoldsAfterAWait,
}

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Limit {
  LimitOfTheBlock,
  OwnLimit,
}

/// What a call has shown outside. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  waited: bool,
  told: Told,
  dropped: usize,
  declared: bool,
  ran: bool,
  picked: usize,
  warned: usize,
  goes_on: bool,
}

/// What no call has shown yet.
const UNTOLD: Shown = Shown {
  waited: false,
  told: Told::Nothing,
  dropped: 0,
  declared: false,
  ran: false,
  picked: 0,
  warned: 0,
  goes_on: true,
};

/// The calls that a replay has made, each with its choices.
type Made = BTreeSet<String>;

struct KitDriver {
  kit: Kit,
  shown: Shown,
  made: Rc<RefCell<Made>>,
}

impl KitDriver {
  fn new() -> Self {
    Self { kit: Kit::new(), shown: UNTOLD, made: Rc::default() }
  }

  fn publish(&mut self) {
    let (matched, waited) = self.kit.publish();
    let told = if matched == 1 { Told::Value } else { Told::Nothing };
    self.show("publish".to_owned(), Shown { waited, told, ..UNTOLD });
  }

  fn declare(&mut self, layer: Layer, trouble: Trouble, drop_panics: bool) -> QuintResult {
    let declared = self.kit.declare(layer, trouble, drop_panics);
    let shown = Shown {
      waited: declared.waited,
      told: told_by(declared.told)?,
      dropped: declared.dropped,
      declared: declared.known,
      ..UNTOLD
    };
    self.show(format!("{layer:?} {trouble:?} {drop_panics}"), shown);
    Ok(())
  }

  fn await_assert(&mut self, assertion: Assertion) -> QuintResult {
    let (told, ran) = self.kit.await_assert(assertion == Assertion::HoldsAfterAWait);
    self.show(format!("{assertion:?}"), Shown { told: told_by(told)?, ran, ..UNTOLD });
    Ok(())
  }

  fn receive_while(&mut self, limit: Limit) {
    let picked = self.kit.receive_while(limit == Limit::OwnLimit).len();
    self.show(format!("{limit:?}"), Shown { told: Told::Value, picked, ..UNTOLD });
  }

  fn report_dropped(&mut self, has_sender: bool) {
    let warned = self.kit.report_dropped(has_sender);
    self.show(format!("dropped {has_sender}"), Shown { told: Told::Value, warned, ..UNTOLD });
  }

  fn show(&mut self, call: String, shown: Shown) {
    self.shown = shown;
    self.made.borrow_mut().insert(call);
  }
}

fn told_by(heard: Result<(), String>) -> QuintResult<Told> {
  match heard {
    | Ok(()) => Ok(Told::Value),
    | Err(text) if text == FUNCTION_PANIC => Ok(Told::CodePanic),
    | Err(text) if text == REGISTRY_MISSING => Ok(Told::KitFailure),
    | Err(text) if text == DROP_PANIC => Ok(Told::DropPanic),
    | Err(text) => Err(io::Error::other(format!("the call fails with `{text}`")).into()),
  }
}

impl ReplayDriver for KitDriver {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => {
        (self.kit, self.shown) = (Kit::new(), UNTOLD);
      },
      | "publish" | "mutantEventKeepsTheLock" => self.publish(),
      | "declare" => self.declare(pick(step, "layer")?, pick(step, "trouble")?, pick(step, "dropPanics")?)?,
      | "mutantConversionKeepsTheLock" => self.declare(pick(step, "layer")?, Trouble::Fine, true)?,
      | "mutantPanicsMeet" => self.declare(pick(step, "layer")?, Trouble::ChildPanics, true)?,
      | "awaitAssert" => self.await_assert(pick(step, "assertion")?)?,
      | "mutantExtraWait" => self.await_assert(Assertion::NeverHolds)?,
      | "receiveWhile" => self.receive_while(pick(step, "limit")?),
      | "mutantBlockCutsTheLimit" => self.receive_while(Limit::OwnLimit),
      | "reportDropped" | "mutantDroppedIsSilent" => self.report_dropped(pick(step, "hasSender")?),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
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

/// Every call, with each of its choices.
fn every_call() -> Made {
  let troubles = [Trouble::Fine, Trouble::ChildPanics, Trouble::ParentPanics];
  let declared = [Layer::Spec, Layer::Registry, Layer::Hierarchy]
    .into_iter()
    .flat_map(|layer| troubles.map(|trouble| (layer, trouble)))
    .chain([(Layer::Spec, Trouble::RegistryMissing)])
    .flat_map(|(layer, trouble)| [false, true].map(|drop_panics| format!("{layer:?} {trouble:?} {drop_panics}")));
  let others =
    ["publish", "NeverHolds", "HoldsAfterAWait", "LimitOfTheBlock", "OwnLimit", "dropped false", "dropped true"];
  declared.chain(others.map(str::to_owned)).collect()
}

fn matches_the_model(mode: ReplayMode) {
  let driver = KitDriver::new();
  let made = Rc::clone(&driver.made);
  replay(mode, WALKS, driver).unwrap_or_else(|error| panic!("the test kit leaves the model: {error:#}"));
  assert_eq!(*made.borrow(), every_call(), "the walks make every call");
}

/// Returns whether the two differ only in what `repair` changes in the model.
fn differs_only(model: &Shown, kit: &Shown, repair: impl FnOnce(&mut Shown)) -> bool {
  let mut repaired = *model;
  repair(&mut repaired);
  model != kit && repaired == *kit
}

/// A broken model, and whether a state of it differs from the one of the test kit as it should.
type Mutant = (&'static str, fn(&Shown, &Shown) -> bool);

const MUTANTS: [Mutant; 6] = [
  ("mutantEventKeepsTheLock", |model, kit| model.waited && differs_only(model, kit, |shown| shown.waited = false)),
  ("mutantConversionKeepsTheLock", |model, kit| {
    model.waited && model.declared && differs_only(model, kit, |shown| shown.waited = false)
  }),
  ("mutantPanicsMeet", |model, kit| {
    (model.told, model.goes_on) == (Told::Nothing, false)
      && differs_only(model, kit, |shown| (shown.told, shown.goes_on) = (Told::CodePanic, true))
  }),
  ("mutantExtraWait", |model, kit| model.ran && differs_only(model, kit, |shown| shown.ran = false)),
  ("mutantBlockCutsTheLimit", |model, kit| model.picked == 0 && differs_only(model, kit, |shown| shown.picked = 1)),
  ("mutantDroppedIsSilent", |model, kit| model.warned == 0 && differs_only(model, kit, |shown| shown.warned = 1)),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (action, differs) in MUTANTS {
    assert_rejected_at(action, KitDriver::new(), &[action], differs, |driver| replay(mode, (action, 10, 1), driver));
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn registry_and_wait_matches_quint_spec() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn registry_and_wait_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
fn registry_and_wait_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn registry_and_wait_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}
