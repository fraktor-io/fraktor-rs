// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `specs/boundary/classic_testkit_registry_and_wait_boundary.qnt` on a real `FraktorSpec` and a real
//! `EventSinkRegistry` (#4224, #4240).
//!
//! The intercept of the model runs on a real `FraktorSpec` on a thread of its own. Its own filter is the one whose
//! count the replay reads, and the events reach that filter through the event stream and the sink of its system.
//!
//! Two panics at once would end this process, so a declaration without a guard fails the replay with `SIGABRT`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::EventSink;
use fraktor_actor_kernel::kernel::actor::Dropped;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::given_function_drop_test::{text_of_panic, DROP_PANIC, FUNCTION_PANIC};
use super::registry_and_wait_test::{dilated, Asked, Kit, Layer, Trouble, AMPLE, REGISTRY_MISSING, SHORT};
use crate::event_filter::{EventFilter, EventSinkRegistry};
use crate::fraktorspec::FraktorSpec;
use crate::tests::{assert_rejected_at, pick};

const SPEC: &str = "specs/boundary/classic_testkit_registry_and_wait_boundary.qnt";
const MAIN: &str = "classic_testkit_registry_and_wait_boundary";
const SEED: &str = "0x4224";

/// The action that the walks take, their number, and their length.
type Walks = (&'static str, usize, usize);

/// Enough walks for every call to end in every way that it can. The second ones stay with the intercepts.
const WALKS: [Walks; 2] = [("step", 60, 12), ("stepIntercept", 60, 14)];

/// The text that the filter of an intercept expects, and the one of another event.
const EXPECTED: &str = "expected";
const OTHER: &str = "something else";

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

/// How many matches the filter of an intercept wants. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Wanted {
  AnyNumber,
  Once,
}

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Leeway {
  Ample,
  Brief,
}

/// The event of another thread. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Kind {
  Expected,
  OtherText,
  OfTheSink,
}

/// The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Ending {
  Answers,
  Panics,
}

/// How far the offer of an event is. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Offer {
  NotOffered,
  InFlight,
  Answered,
  Panicked,
}

/// How far an intercept is. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Intercept {
  NotStarted,
  Open,
  AwaitsMatch,
  Returned,
  TimedOut,
  TooMany,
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
  wanted: Wanted,
  leeway: Leeway,
  kind: Kind,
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
  wanted: Wanted::AnyNumber,
  leeway: Leeway::Ample,
  kind: Kind::Expected,
  offer: Offer::NotOffered,
  intercept: Intercept::NotStarted,
  counted: 0,
};

/// The calls that a replay has made, each with its choices.
type Made = BTreeSet<String>;

/// An event that answers only when the model says so: the filters read its text as the listener writes it.
struct Slow {
  text: &'static str,
  enters: Sender<()>,
  ending: Mutex<Option<Receiver<Ending>>>,
}

impl Slow {
  fn answer(&self) {
    let Some(ending) = self.ending.lock().ok().and_then(|mut ending| ending.take()) else { return };
    self.enters.send(()).expect("the driver waits for the event");
    assert!(ending.recv() == Ok(Ending::Answers), "{FUNCTION_PANIC}");
  }
}

impl fmt::Display for Slow {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.answer();
    formatter.write_str(self.text)
  }
}

/// An offer of another thread to the filters.
struct OpenOffer {
  ends: Sender<Ending>,
  offer: JoinHandle<Result<(), String>>,
}

/// The system of an intercept, as other threads see it.
#[derive(Clone)]
struct Host {
  stream: EventStream,
  sink: Arc<dyn EventSink>,
  dead_letters: ActorRef,
  registry: Arc<EventSinkRegistry>,
  id: usize,
}

impl Host {
  /// Returns what other threads see of `spec`, whose next filter is the one of the intercept.
  fn of(spec: &FraktorSpec) -> Self {
    let (system, registry) = (spec.system(), spec.event_registry());
    let before = registry.arm(EventFilter::debug());
    registry.disarm(before);
    Self {
      stream: system.event_stream(),
      sink: system.event_sink().expect("the sink of the spec"),
      dead_letters: system.dead_letters(),
      registry,
      id: before + 1,
    }
  }

  /// Begins to offer an event of `kind` on another thread.
  fn offer(&self, kind: Kind) -> OpenOffer {
    let (host, (enters, entered), (ends, ending)) = (self.clone(), mpsc::channel(), mpsc::channel());
    let text = if kind == Kind::OtherText { OTHER } else { EXPECTED };
    let slow = Slow { text, enters, ending: Mutex::new(Some(ending)) };
    let offer = thread::spawn(move || {
      text_of_panic(|| match kind {
        | Kind::OfTheSink => host.sink.publish(&Asked::saying(EXPECTED, || slow.answer())),
        | _ => host.stream.publish(dropped(slow, host.dead_letters)),
      })
    });
    entered.recv_timeout(dilated(AMPLE)).expect("the event is asked");
    OpenOffer { ends, offer }
  }
}

/// An intercept on a real spec, which runs on a thread of its own.
struct OpenIntercept {
  host: Host,
  wanted: Wanted,
  leeway: Leeway,
  closes: Sender<()>,
  returned: Receiver<Result<(), String>>,
  offer: Option<OpenOffer>,
}

impl OpenIntercept {
  fn begin(wanted: Wanted, leeway: Leeway) -> Self {
    let ((opens, opened), (closes, closed), (returns, returned)) = (mpsc::channel(), mpsc::channel(), mpsc::channel());
    thread::spawn(move || {
      let mut spec = FraktorSpec::new("RegistryAndWaitIntercept");
      let (registry, host) = (spec.event_registry(), Host::of(&spec));
      let time = if leeway == Leeway::Ample { AMPLE * 4 } else { SHORT };
      let mut closed_at = Instant::now();
      let told = text_of_panic(|| {
        registry.with_filters((&mut spec, FraktorSpec::system_mut), &[filter(wanted)], dilated(time), |_| {
          opens.send(host).expect("the driver waits for the intercept");
          closed.recv().expect("the driver ends the code of the intercept");
          closed_at = Instant::now();
        });
      });
      let early = told.as_ref().is_err_and(|text| found_by(text) == Some(0)) && closed_at.elapsed() < dilated(time);
      returns.send(if early { Err("the intercept gives up before its leeway is over".to_owned()) } else { told })
    });
    let host = opened.recv_timeout(dilated(AMPLE)).expect("the intercept runs its code");
    Self { host, wanted, leeway, closes, returned, offer: None }
  }

  /// Returns how far the intercept is, and the count of its filter. `over` tells whether it has to end by
  /// now: then a slow machine gets time for it.
  fn watch(&self, over: bool, shown: Shown) -> QuintResult<(Intercept, usize)> {
    match self.returned.recv_timeout(dilated(if over { AMPLE } else { SHORT })) {
      | Err(_) => Ok((Intercept::AwaitsMatch, self.host.registry.matched(self.host.id))),
      // The filter is gone, and a filter that checks a count ends well with that count alone.
      | Ok(Ok(())) => Ok((Intercept::Returned, if self.wanted == Wanted::Once { 1 } else { shown.counted })),
      | Ok(Err(text)) => match found_by(&text) {
        | Some(0) => Ok((Intercept::TimedOut, 0)),
        | Some(found) => Ok((Intercept::TooMany, found)),
        | None => Err(io::Error::other(text).into()),
      },
    }
  }
}

/// An event whose warning ends with the text of `message`, which the listener asks for.
fn dropped(message: impl fmt::Display + Send + Sync + 'static, recipient: ActorRef) -> Dropped {
  Dropped::new(Message::with_display(message), "the queue is full", None, recipient)
}

/// The filter of an intercept.
fn filter(wanted: Wanted) -> EventFilter {
  let filter = EventFilter::warning().pattern(&format!("{EXPECTED}$"));
  if wanted == Wanted::Once {
    filter.with_occurrences(1)
  } else {
    filter
  }
}

/// Returns the count that the failure of an intercept names.
fn found_by(text: &str) -> Option<usize> {
  text.split_once("but found ")?.1.split_whitespace().next()?.parse().ok()
}

thread_local! {
  /// The spec whose event runs an intercept.
  static OWN_EVENT: RefCell<Option<(FraktorSpec, Option<Intercept>)>> = const { RefCell::new(None) };
}

/// An event that runs an intercept as the listener writes its text.
struct Nested;

impl fmt::Display for Nested {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    OWN_EVENT.with_borrow_mut(|own| {
      let Some((spec, end @ None)) = own else { return };
      let (registry, leeway, started) = (spec.event_registry(), dilated(AMPLE), Instant::now());
      registry.with_filters((spec, FraktorSpec::system_mut), &[filter(Wanted::AnyNumber)], leeway, |_| ());
      *end = Some(if started.elapsed() < leeway { Intercept::Returned } else { Intercept::TimedOut });
    });
    formatter.write_str(EXPECTED)
  }
}

struct KitDriver {
  kit: Kit,
  open: Option<OpenIntercept>,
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

  fn open_intercept(&mut self, wanted: Wanted, leeway: Leeway) {
    let open = OpenIntercept::begin(wanted, leeway);
    let counted = open.host.registry.matched(open.host.id);
    self.open = Some(open);
    let shown = Shown { told: Told::Value, wanted, leeway, intercept: Intercept::Open, counted, ..UNTOLD };
    self.show(format!("opens {wanted:?} {leeway:?}"), shown);
  }

  fn begin_offer(&mut self, kind: Kind) {
    let open = self.open.as_mut().expect("the model offers an event beside an intercept");
    let begun = open.host.offer(kind);
    let offer = if begun.offer.is_finished() { Offer::NotOffered } else { Offer::InFlight };
    open.offer = Some(begun);
    let before = self.shown;
    self.show(format!("begins {kind:?} {:?}", before.intercept), Shown { told: Told::Value, kind, offer, ..before });
  }

  fn close_intercept(&mut self) -> QuintResult {
    let (open, before) = (self.open.as_ref().expect("the model closes an open intercept"), self.shown);
    open.closes.send(()).expect("the code of the intercept runs");
    let waits = (open.wanted, open.leeway, before.counted) == (Wanted::Once, Leeway::Ample, 0);
    let (intercept, counted) = open.watch(!waits, before)?;
    let beside = if before.offer == Offer::InFlight { format!("{:?}", before.kind) } else { "no offer".to_owned() };
    let call = format!("closes {intercept:?} beside {beside}");
    self.show(call, Shown { told: Told::Value, intercept, counted, ..before });
    Ok(())
  }

  fn end_offer(&mut self, ending: Ending) -> QuintResult {
    let (open, before) = (self.open.as_mut().expect("the offer has an intercept"), self.shown);
    let OpenOffer { ends, offer } = open.offer.take().expect("the model ends an open offer");
    ends.send(ending).expect("the event waits for its end");
    let told = offer.join().expect("the thread of the event keeps its panic");
    let offer = if told.is_ok() { Offer::Answered } else { Offer::Panicked };
    let (intercept, counted) = match before.intercept {
      | Intercept::Open => (Intercept::Open, open.host.registry.matched(open.host.id)),
      | Intercept::AwaitsMatch => open.watch((before.kind, ending) == (Kind::Expected, Ending::Answers), before)?,
      | over => (over, before.counted),
    };
    let call = format!("{ending:?} {:?} {:?}", before.kind, before.intercept);
    self.show(call, Shown { told: told_by(told)?, offer, intercept, counted, ..before });
    Ok(())
  }

  fn intercept_in_own_event(&mut self) {
    let spec = FraktorSpec::new("RegistryAndWaitOwnEvent");
    let (host, outer) = (Host::of(&spec), filter(Wanted::AnyNumber));
    let id = host.registry.arm(outer);
    OWN_EVENT.set(Some((spec, None)));
    host.stream.publish(dropped(Nested, host.dead_letters));
    let (_spec, end) = OWN_EVENT.take().expect("the spec is still there");
    let offer = if host.registry.matched(id) == 1 { Offer::Answered } else { Offer::NotOffered };
    let intercept = end.unwrap_or(Intercept::NotStarted);
    self.show("own event".to_owned(), Shown { told: Told::Value, offer, intercept, ..UNTOLD });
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
      | "openIntercept" => self.open_intercept(pick(step, "wanted")?, pick(step, "leeway")?),
      | "beginOffer" => self.begin_offer(pick(step, "kind")?),
      | "closeIntercept"
      | "mutantWaitIsSkipped"
      | "mutantLeewayIsIgnored"
      | "mutantOtherOfferIsAwaited"
      | "mutantSurplusIsSilent" => self.close_intercept()?,
      | "endOffer" => self.end_offer(pick(step, "ending")?)?,
      | "mutantOtherOfferEndsTheWait" | "mutantOtherEventCounts" | "mutantFutureMatchIsLost" => {
        self.end_offer(Ending::Answers)?;
      },
      | "mutantPanicCounts" => self.end_offer(Ending::Panics)?,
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
  let opens = ["AnyNumber", "Once"].into_iter().flat_map(|wanted| ["Ample", "Brief"].map(|time| (wanted, time)));
  let opens = opens.map(|(wanted, leeway)| format!("opens {wanted} {leeway}"));
  let kinds = ["Expected", "OtherText", "OfTheSink"];
  let begins = kinds.into_iter().flat_map(|kind| ["Open", "AwaitsMatch"].map(|end| format!("begins {kind} {end}")));
  let closed = ["AwaitsMatch", "Returned", "TimedOut"];
  let closes = closed.into_iter().flat_map(|end| {
    ["Expected", "OtherText", "OfTheSink", "no offer"].map(|beside| format!("closes {end} beside {beside}"))
  });
  let ends = ["Answers", "Panics"].into_iter().flat_map(move |ending| {
    let befores = ["Open", "AwaitsMatch", "Returned", "TimedOut"];
    kinds.into_iter().flat_map(move |kind| befores.map(|before| format!("{ending} {kind} {before}")))
  });
  let offers = opens.chain(begins).chain(closes).chain(ends);
  let others =
    ["publish", "NeverHolds", "HoldsAfterAWait", "LimitOfTheBlock", "OwnLimit", "dropped false", "dropped true"];
  let last = ["own event", "closes TooMany beside no offer"];
  declared.chain(others.map(str::to_owned)).chain(offers).chain(last.map(str::to_owned)).collect()
}

fn matches_the_model(mode: ReplayMode) {
  let made = Rc::<RefCell<Made>>::default();
  for walks in WALKS {
    let driver = KitDriver { made: Rc::clone(&made), ..KitDriver::new() };
    replay(mode, walks, driver).unwrap_or_else(|error| panic!("the test kit leaves the model: {error:#}"));
  }
  let (made, every) = (made.borrow(), every_call());
  assert_eq!(every.difference(&made).collect::<Vec<_>>(), Vec::<&String>::new(), "the walks make every call");
}

/// Returns whether the two differ only in what `repair` changes in the model.
fn differs_only(model: &Shown, kit: &Shown, repair: impl FnOnce(&mut Shown)) -> bool {
  let mut repaired = *model;
  repair(&mut repaired);
  model != kit && repaired == *kit
}

/// The walks to a broken action, that action, and whether a state of it differs from the one of the test kit as it should.
type Mutant = (Walks, &'static str, fn(&Shown, &Shown) -> bool);

const MUTANTS: [Mutant; 15] = [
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
    model.intercept == Intercept::TimedOut && differs_only(model, kit, |shown| shown.intercept = Intercept::AwaitsMatch)
  }),
  (("stepToIgnoredLeeway", 10, 2), "mutantLeewayIsIgnored", |model, kit| {
    (model.leeway, model.intercept) == (Leeway::Brief, Intercept::AwaitsMatch)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::TimedOut)
  }),
  (("stepToAwaitedOffer", 10, 3), "mutantOtherOfferIsAwaited", |model, kit| {
    (model.offer, model.intercept) == (Offer::InFlight, Intercept::AwaitsMatch)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::Returned)
  }),
  (("stepToEndedWait", 10, 4), "mutantOtherOfferEndsTheWait", |model, kit| {
    (model.offer, model.intercept) == (Offer::Answered, Intercept::TimedOut)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::AwaitsMatch)
  }),
  (("stepToCountedOther", 10, 3), "mutantOtherEventCounts", |model, kit| {
    model.kind != Kind::Expected && model.counted == 1 && differs_only(model, kit, |shown| shown.counted = 0)
  }),
  (("stepToLostMatch", 10, 4), "mutantFutureMatchIsLost", |model, kit| {
    (model.intercept, model.counted) == (Intercept::AwaitsMatch, 0)
      && differs_only(model, kit, |shown| (shown.intercept, shown.counted) = (Intercept::Returned, 1))
  }),
  (("stepToCountedPanic", 10, 3), "mutantPanicCounts", |model, kit| {
    (model.offer, model.counted) == (Offer::Panicked, 1) && differs_only(model, kit, |shown| shown.counted = 0)
  }),
  (("stepToSilentSurplus", 10, 6), "mutantSurplusIsSilent", |model, kit| {
    (model.intercept, model.counted) == (Intercept::Returned, 2)
      && differs_only(model, kit, |shown| shown.intercept = Intercept::TooMany)
  }),
  (("mutantOwnOfferIsAwaited", 10, 1), "mutantOwnOfferIsAwaited", |model, kit| {
    model.intercept == Intercept::TimedOut && differs_only(model, kit, |shown| shown.intercept = Intercept::Returned)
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
