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

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::logging::EventSink;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::given_function_drop_test::{text_of_panic, DROP_PANIC, FUNCTION_PANIC};
use super::registry_and_wait_test::{dilated, Asked, Kit, Layer, Trouble, AMPLE, REGISTRY_MISSING, SHORT};
use crate::event_filter::{EventFilter, EventSinkRegistry};
use crate::tests::{assert_rejected_at, pick};

const SPEC: &str = "specs/boundary/classic_testkit_registry_and_wait_boundary.qnt";
const MAIN: &str = "classic_testkit_registry_and_wait_boundary";
const SEED: &str = "0x4224";

/// The action that the walks take, their number, and their length.
type Walks = (&'static str, usize, usize);

/// Enough walks for every call to end in every way that it can.
const WALKS: Walks = ("step", 60, 12);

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

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Leeway {
  Ample,
  Brief,
}

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Ending {
  Matches,
  Panics,
}

/// How far the offer of an event is. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Offer {
  NotOffered,
  InFlight,
  Matched,
  Panicked,
}

/// How far an intercept is whose code is over. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Intercept {
  NotStarted,
  AwaitsOffer,
  Returned,
  GaveUp,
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
  offer: Offer,
  intercept: Intercept,
  counted: usize,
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
  offer: Offer::NotOffered,
  intercept: Intercept::NotStarted,
  counted: 0,
};

/// The calls that a replay has made, each with its choices.
type Made = BTreeSet<String>;

/// Runs an intercept that ends its code at once. Returns how it ends, and the count that it then reads of
/// the filter `id`. `closes` runs as its code ends.
fn intercept(registry: &EventSinkRegistry, id: usize, leeway: Duration, closes: impl FnOnce()) -> (Intercept, usize) {
  let closed = Cell::new(Instant::now());
  registry.with_filters(&[EventFilter::error()], 0, leeway, || {
    closes();
    closed.set(Instant::now());
  });
  let end = if closed.get().elapsed() < leeway { Intercept::Returned } else { Intercept::GaveUp };
  (end, registry.matched(id))
}

/// An event that another thread offers to a real registry. It answers only when the model says so. It goes
/// to the sink, since the event stream carries only events of the kernel, which answer at once.
struct OpenOffer {
  registry: EventSinkRegistry,
  id: usize,
  ends: Sender<Ending>,
  offer: JoinHandle<Result<(), String>>,
  intercept: Option<Receiver<(Intercept, usize)>>,
}

impl OpenOffer {
  fn begin() -> Self {
    let registry = EventSinkRegistry::new();
    let id = registry.arm(EventFilter::warning());
    let (of_offer, (enters, entered), (ends, ending)) = (registry.clone(), mpsc::channel(), mpsc::channel());
    let offer = thread::spawn(move || {
      text_of_panic(|| {
        of_offer.publish(&Asked::new(|| {
          enters.send(()).expect("the driver waits for the event");
          assert!(ending.recv() == Ok(Ending::Matches), "{FUNCTION_PANIC}");
        }));
      })
    });
    entered.recv().expect("the event is asked for its level");
    Self { registry, id, ends, offer, intercept: None }
  }

  /// Ends the code of an intercept on a third thread, and returns how far that intercept gets.
  fn close_intercept(&mut self, leeway: Leeway) -> (Intercept, usize) {
    let (leeway, patience) = match leeway {
      | Leeway::Ample => (dilated(AMPLE * 4), dilated(SHORT)),
      | Leeway::Brief => (dilated(SHORT), dilated(AMPLE)),
    };
    let (registry, id) = (self.registry.clone(), self.id);
    let ((closes, closed), (returns, returned)) = (mpsc::channel(), mpsc::channel());
    thread::spawn(move || {
      returns.send(intercept(&registry, id, leeway, || closes.send(()).expect("the driver waits for the intercept")))
    });
    closed.recv().expect("the intercept runs its code");
    let end = returned.recv_timeout(patience);
    self.intercept = end.is_err().then_some(returned);
    end.unwrap_or((Intercept::AwaitsOffer, 0))
  }

  /// Lets the event answer. Returns what its thread hears, and how far an intercept gets that still waits.
  fn end(self, ending: Ending) -> (Result<(), String>, Offer, Option<(Intercept, usize)>) {
    self.ends.send(ending).expect("the event waits for its end");
    let told = self.offer.join().expect("the thread of the event keeps its panic");
    let offer = match (&told, self.registry.matched(self.id)) {
      | (Ok(()), 1) => Offer::Matched,
      | (Ok(()), _) => Offer::NotOffered,
      | (Err(_), _) => Offer::Panicked,
    };
    let end = self.intercept.map(|end| end.recv_timeout(dilated(AMPLE)).unwrap_or((Intercept::AwaitsOffer, 0)));
    (told, offer, end)
  }
}

struct KitDriver {
  kit: Kit,
  open: Option<OpenOffer>,
  shown: Shown,
  made: Rc<RefCell<Made>>,
}

impl KitDriver {
  fn new() -> Self {
    Self { kit: Kit::new(), open: None, shown: UNTOLD, made: Rc::default() }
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

  fn begin_offer(&mut self) {
    let open = OpenOffer::begin();
    let offer = if open.offer.is_finished() { Offer::NotOffered } else { Offer::InFlight };
    self.open = Some(open);
    self.show("an offer begins".to_owned(), Shown { told: Told::Value, offer, ..UNTOLD });
  }

  fn close_intercept(&mut self, leeway: Leeway) {
    let open = self.open.as_mut().expect("the model closes an intercept beside an open offer");
    let (intercept, counted) = open.close_intercept(leeway);
    self.show(format!("{leeway:?}"), Shown { intercept, counted, ..self.shown });
  }

  fn end_offer(&mut self, ending: Ending) -> QuintResult {
    let open = self.open.take().expect("the model ends an open offer");
    let before = self.shown;
    let (told, offer, end) = open.end(ending);
    let (intercept, counted) = end.unwrap_or((before.intercept, before.counted));
    let shown = Shown { told: told_by(told)?, offer, intercept, counted, ..before };
    self.show(format!("{ending:?} {:?}", before.intercept), shown);
    Ok(())
  }

  fn intercept_in_own_event(&mut self) {
    let registry = EventSinkRegistry::new();
    let (id, end) = (registry.arm(EventFilter::warning()), Cell::new((Intercept::NotStarted, 0)));
    registry.publish(&Asked::new(|| end.set(intercept(&registry, id, dilated(AMPLE), || ()))));
    let offer = if registry.matched(id) == 1 { Offer::Matched } else { Offer::NotOffered };
    let (intercept, counted) = end.get();
    self.show("own event".to_owned(), Shown { told: Told::Value, offer, intercept, counted, ..UNTOLD });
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
        (self.kit, self.open, self.shown) = (Kit::new(), None, UNTOLD);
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
      | "beginOffer" => self.begin_offer(),
      | "closeIntercept" => self.close_intercept(pick(step, "leeway")?),
      | "mutantWaitIsSkipped" => self.close_intercept(Leeway::Ample),
      | "mutantLeewayIsIgnored" => self.close_intercept(Leeway::Brief),
      | "endOffer" => self.end_offer(pick(step, "ending")?)?,
      | "mutantWakesBeforeTheCount" => self.end_offer(Ending::Matches)?,
      | "mutantPanicKeepsTheOffer" => self.end_offer(Ending::Panics)?,
      | "interceptInOwnEvent" | "mutantOwnOfferIsAwaited" => self.intercept_in_own_event(),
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
  let offers = [
    "an offer begins",
    "Ample",
    "Brief",
    "Matches AwaitsOffer",
    "Matches GaveUp",
    "Panics AwaitsOffer",
    "Panics GaveUp",
    "own event",
  ];
  let others =
    ["publish", "NeverHolds", "HoldsAfterAWait", "LimitOfTheBlock", "OwnLimit", "dropped false", "dropped true"];
  declared.chain(others.map(str::to_owned)).chain(offers.map(str::to_owned)).collect()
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

/// The walks to a broken action, that action, and whether a state of it differs from the one of the test kit as it should.
type Mutant = (Walks, &'static str, fn(&Shown, &Shown) -> bool);

const MUTANTS: [Mutant; 11] = [
  (("mutantEventKeepsTheLock", 10, 1), "mutantEventKeepsTheLock", |model, kit| {
    model.waited && differs_only(model, kit, |shown| shown.waited = false)
  }),
  (("mutantConversionKeepsTheLock", 10, 1), "mutantConversionKeepsTheLock", |model, kit| {
    model.waited && model.declared && differs_only(model, kit, |shown| shown.waited = false)
  }),
  (("mutantPanicsMeet", 10, 1), "mutantPanicsMeet", |model, kit| {
    (model.told, model.goes_on) == (Told::Nothing, false)
      && differs_only(model, kit, |shown| (shown.told, shown.goes_on) = (Told::CodePanic, true))
  }),
  (("mutantExtraWait", 10, 1), "mutantExtraWait", |model, kit| {
    model.ran && differs_only(model, kit, |shown| shown.ran = false)
  }),
  (("mutantBlockCutsTheLimit", 10, 1), "mutantBlockCutsTheLimit", |model, kit| {
    model.picked == 0 && differs_only(model, kit, |shown| shown.picked = 1)
  }),
  (("mutantDroppedIsSilent", 10, 1), "mutantDroppedIsSilent", |model, kit| {
    model.warned == 0 && differs_only(model, kit, |shown| shown.warned = 1)
  }),
  (("stepToSkippedWait", 10, 2), "mutantWaitIsSkipped", |model, kit| {
    (model.offer, model.intercept) == (Offer::InFlight, Intercept::Returned)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::AwaitsOffer)
  }),
  (("stepToIgnoredLeeway", 10, 2), "mutantLeewayIsIgnored", |model, kit| {
    (model.offer, model.intercept) == (Offer::InFlight, Intercept::AwaitsOffer)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::GaveUp)
  }),
  (("stepToEarlyWake", 10, 3), "mutantWakesBeforeTheCount", |model, kit| {
    (model.offer, model.counted) == (Offer::Matched, 0) && differs_only(model, kit, |shown| shown.counted = 1)
  }),
  (("stepToKeptOffer", 10, 3), "mutantPanicKeepsTheOffer", |model, kit| {
    (model.offer, model.intercept) == (Offer::Panicked, Intercept::AwaitsOffer)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::Returned)
  }),
  (("mutantOwnOfferIsAwaited", 10, 1), "mutantOwnOfferIsAwaited", |model, kit| {
    model.intercept == Intercept::GaveUp && differs_only(model, kit, |shown| shown.intercept = Intercept::Returned)
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (walks, action, differs) in MUTANTS {
    assert_rejected_at(action, KitDriver::new(), &[action], differs, |driver| replay(mode, walks, driver));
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
