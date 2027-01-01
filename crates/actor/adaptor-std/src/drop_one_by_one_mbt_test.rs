// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the walks of `specs/boundary/std_drop_one_by_one_boundary.qnt` on the real guard (#4089).
//!
//! The values of a walk panic as they go, and some of them panic with a payload whose own drop
//! panics. Two panics that meet would end this process. So a value first looks whether another panic
//! still unwinds: then it notes the meeting and goes quietly. A payload says when it is dropped,
//! which is when a catch has stopped its panic.

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  env, io, mem,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::Arc,
  thread,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use crate::drop_one_by_one::DropOneByOne;

const SPEC: &str = "specs/boundary/std_drop_one_by_one_boundary.qnt";
const MAIN: &str = "std_drop_one_by_one_boundary";
const SEED: &str = "0x4089";
/// The walks of a step: how many, and how long.
type Walks = (&'static str, usize, usize);
/// Walks through every call, and short ones that end with two values of every kind.
const WALKS: [Walks; 2] = [("walk", 100, 6), ("walkToEnd", 200, 3)];

/// How a value goes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Fate {
  Quiet,
  Fails,
  FailsTwice,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  Open,
  Unused,
  Unwound,
  HandedOver,
}

/// What the values of one walk have shown.
#[derive(Default)]
struct Watch {
  alive: AtomicUsize,
  met: AtomicUsize,
  /// The panics of values whose payload nobody has dropped yet.
  unwinding: AtomicUsize,
  /// Whether the owner of the guard panics. Every value then goes while that panic unwinds.
  owner_unwinds: AtomicBool,
  walk_is_over: AtomicBool,
}

/// A value of the user.
struct Value {
  fate: Fate,
  watch: Arc<Watch>,
}

impl Value {
  fn new(fate: Fate, watch: &Arc<Watch>) -> Self {
    watch.alive.fetch_add(1, Ordering::SeqCst);
    Self { fate, watch: Arc::clone(watch) }
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    let watch = &self.watch;
    watch.alive.fetch_sub(1, Ordering::SeqCst);
    if self.fate == Fate::Quiet || watch.walk_is_over.load(Ordering::SeqCst) {
      return;
    }
    let another_unwinds = watch.unwinding.load(Ordering::SeqCst) > 0
      || (thread::panicking() && !watch.owner_unwinds.load(Ordering::SeqCst));
    if another_unwinds {
      watch.met.fetch_add(1, Ordering::SeqCst);
      return;
    }
    watch.unwinding.fetch_add(1, Ordering::SeqCst);
    resume_unwind(Box::new(Payload { fails: self.fate == Fate::FailsTwice, watch: Arc::clone(watch) }));
  }
}

/// What a value panics with.
struct Payload {
  fails: bool,
  watch: Arc<Watch>,
}

impl Drop for Payload {
  fn drop(&mut self) {
    self.watch.unwinding.fetch_sub(1, Ordering::SeqCst);
    if self.fails {
      resume_unwind(Box::new(PayloadPanic));
    }
  }
}

/// The panic of a payload.
struct PayloadPanic;

/// The panic of the owner, which no value may hide.
struct OwnPanic;

/// What the owner sees. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  held: Vec<Fate>,
  alive: usize,
  met: usize,
  caller_panics: usize,
  lost_panics: usize,
  /// Only the state of the guard has the notes of the replay.
  #[serde(skip)]
  notes: Option<Rc<RefCell<Notes>>>,
}

/// What the walks have done, and the first step of each walk that left the model.
#[derive(Debug, Default)]
struct Notes {
  walks: usize,
  last: String,
  has_left: bool,
  /// The ends of the guard, each with the values that it held.
  ends: BTreeSet<String>,
  left: Vec<(String, Vec<&'static str>)>,
}

/// Always equal, because a replay stops at the first difference and would leave the later walks out.
/// The notes keep the difference instead.
impl PartialEq for Seen {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.notes.is_none() { (self, other) } else { (other, self) };
    let fields = [
      ("phase", model.phase != real.phase),
      ("held", model.held != real.held),
      ("alive", model.alive != real.alive),
      ("met", model.met != real.met),
      ("callerPanics", model.caller_panics != real.caller_panics),
      ("lostPanics", model.lost_panics != real.lost_panics),
    ];
    let differing: Vec<_> = fields.into_iter().filter_map(|(field, differs)| differs.then_some(field)).collect();
    let mut notes = real.notes.as_ref().expect("the state of a guard").borrow_mut();
    if !differing.is_empty() && !notes.has_left {
      notes.has_left = true;
      let action = notes.last.clone();
      notes.left.push((action, differing));
    }
    true
  }
}

/// What takes the place of the drop of the guard.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flaw {
  None,
  /// The collection drops its values by itself.
  AllInOneGo,
  /// The first panic ends the drops.
  StopsAtFirst,
}

impl Flaw {
  /// Lets go of `values` in the broken way.
  fn drop_values(self, values: VecDeque<Value>) {
    if self == Self::AllInOneGo {
      return drop(values);
    }
    let mut values = values.into_iter();
    while let Some(value) = values.next() {
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
        mem::forget((payload, values));
        return;
      }
    }
  }
}

/// One guard, and what it has shown.
struct GuardDriver {
  flaw: Flaw,
  guard: Option<DropOneByOne<VecDeque<Value>>>,
  /// What the owner has taken out of the guard.
  taken: VecDeque<Value>,
  watch: Arc<Watch>,
  phase: Phase,
  caller_panics: usize,
  lost_panics: usize,
  notes: Rc<RefCell<Notes>>,
}

impl GuardDriver {
  fn new(flaw: Flaw, notes: Rc<RefCell<Notes>>) -> Self {
    Self {
      flaw,
      guard: Some(DropOneByOne::default()),
      taken: VecDeque::new(),
      watch: Arc::default(),
      phase: Phase::Open,
      caller_panics: 0,
      lost_panics: 0,
      notes,
    }
  }

  fn values(&mut self) -> &mut VecDeque<Value> {
    self.guard.as_mut().expect("the guard is there")
  }

  fn held(&self) -> Vec<Fate> {
    self.guard.iter().flat_map(|guard| guard.iter()).chain(&self.taken).map(|value| value.fate).collect()
  }

  /// Runs `body` as the owner of the guard, which panics itself when `end` says so, and notes each
  /// panic that comes back.
  fn called(&mut self, end: Phase, body: impl FnOnce()) {
    let unwinds = end == Phase::Unwound;
    self.watch.owner_unwinds.store(unwinds, Ordering::SeqCst);
    let outcome = catch_unwind(AssertUnwindSafe(body));
    self.watch.owner_unwinds.store(false, Ordering::SeqCst);
    let is_own = outcome.as_ref().is_err_and(|payload| payload.is::<OwnPanic>());
    self.caller_panics += usize::from(outcome.is_err() && !is_own);
    self.lost_panics += usize::from(unwinds && !is_own);
    // The drop of a payload that came through may panic here as well.
    mem::forget(outcome);
  }

  fn end(&mut self, end: Phase) {
    let held = self.held();
    self.notes.borrow_mut().ends.insert(format!("{end:?} {held:?}"));
    let mut guard = self.guard.take().expect("the guard is there");
    match (self.flaw, end) {
      | (Flaw::None, Phase::Unwound) => self.called(end, move || {
        let _held = guard;
        resume_unwind(Box::new(OwnPanic));
      }),
      | (Flaw::None, _) => self.called(end, move || drop(guard)),
      // A broken drop behind a panic of the owner would end this process, so it comes before that.
      | (flaw, _) => self.called(Phase::Unused, move || flaw.drop_values(mem::take(&mut *guard))),
    }
    self.phase = end;
  }

  fn act(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "putAny" | "fill" | "fillFailing" => {
        let value = Value::new(pick(step, "fate")?, &self.watch);
        self.values().push_back(value);
      },
      | "takeFirst" => {
        let mut value = self.values().pop_front().ok_or_else(|| io::Error::other("the guard is empty"))?;
        value.fate = Fate::Quiet;
      },
      | "finishFull" | "mutantStopsAtFirst" | "mutantAllInOneGo" => self.end(pick(step, "end")?),
      | "mutantHidesOwnPanic" => self.end(Phase::Unwound),
      | "mutantPayloadEscapes" => self.end(Phase::Unused),
      | "handOver" | "mutantHandsOverNothing" => {
        self.taken = self.guard.take().expect("the guard is there").into_inner();
        self.phase = Phase::HandedOver;
      },
      | "rest" => {},
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }
}

/// What the model has picked as `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// A walk may end with a guard that still holds its values.
impl Drop for GuardDriver {
  fn drop(&mut self) {
    self.watch.walk_is_over.store(true, Ordering::SeqCst);
  }
}

impl State<GuardDriver> for Seen {
  fn from_driver(driver: &GuardDriver) -> Result<Self> {
    Ok(Self {
      phase: driver.phase,
      held: driver.held(),
      alive: driver.watch.alive.load(Ordering::SeqCst),
      met: driver.watch.met.load(Ordering::SeqCst),
      caller_panics: driver.caller_panics,
      lost_panics: driver.lost_panics,
      notes: Some(Rc::clone(&driver.notes)),
    })
  }
}

impl ReplayDriver for GuardDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    {
      let mut notes = self.notes.borrow_mut();
      action.clone_into(&mut notes.last);
      if action == "init" {
        (notes.walks, notes.has_left) = (notes.walks + 1, false);
      }
    }
    if action == "init" {
      *self = Self::new(self.flaw, Rc::clone(&self.notes));
      return Ok(());
    }
    self.act(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for GuardDriver {
  type State = Seen;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays `walks` of the model, and returns what they have shown.
fn replay(mode: ReplayMode, (step, samples, steps): Walks, flaw: Flaw) -> Notes {
  let notes = Rc::<RefCell<Notes>>::default();
  let driver = GuardDriver::new(flaw, Rc::clone(&notes));
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned()),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let notes = notes.take();
  assert!(notes.walks > 1, "{step} replayed {} walks", notes.walks);
  notes
}

/// Both ends of a guard with two values, for every way in which the two go.
fn every_end() -> BTreeSet<String> {
  let fates = [Fate::Quiet, Fate::Fails, Fate::FailsTwice];
  let held = fates.iter().flat_map(|first| fates.iter().map(move |second| [*first, *second]));
  held.flat_map(|held| [Phase::Unused, Phase::Unwound].map(|end| format!("{end:?} {held:?}"))).collect()
}

fn matches_the_model(mode: ReplayMode) {
  let mut ends = BTreeSet::new();
  for walks in WALKS {
    let notes = replay(mode, walks, Flaw::None);
    assert_eq!(notes.left, [], "the guard leaves the model");
    ends.extend(notes.ends);
  }
  let wanted = every_end();
  assert_eq!(wanted.difference(&ends).collect::<Vec<_>>(), Vec::<&String>::new(), "no walk ends like this");
}

/// A broken model, and the fields in which each of its walks leaves the guard at the broken step.
const MUTANTS: &[(Walks, &str, &[&str])] = &[
  (("mutantStepStopsAtFirst", 30, 3), "mutantStopsAtFirst", &["alive"]),
  (("mutantStepAllInOneGo", 30, 3), "mutantAllInOneGo", &["met"]),
  (("mutantStepHidesOwnPanic", 30, 3), "mutantHidesOwnPanic", &["callerPanics", "lostPanics"]),
  (("mutantStepPayloadEscapes", 30, 3), "mutantPayloadEscapes", &["callerPanics"]),
  (("mutantStepHandsOverNothing", 30, 3), "mutantHandsOverNothing", &["alive"]),
];

/// Every walk of `notes` that left the model did so at `action`, in exactly `fields`.
fn left_as_named(name: &str, notes: &Notes, action: &str, fields: &[&str]) {
  assert!(!notes.left.is_empty(), "{name}: every walk matches");
  let other = notes.left.iter().find(|(at, differing)| at != action || differing != fields);
  assert_eq!(other, None, "{name}: a walk leaves the model elsewhere than at {action} in {fields:?}");
}

fn rejects_each_mutant(mode: ReplayMode) {
  for (walks, action, fields) in MUTANTS {
    left_as_named(walks.0, &replay(mode, *walks, Flaw::None), action, fields);
  }
}

/// The correct model rejects a guard with either defect. The ends that show it are those with a value
/// behind one that panics.
fn rejects_each_broken_guard(mode: ReplayMode) {
  let stops = replay(mode, WALKS[1], Flaw::StopsAtFirst);
  left_as_named("a guard that stops at the first panic", &stops, "finishFull", &["alive"]);
  let in_one_go = replay(mode, WALKS[1], Flaw::AllInOneGo).left;
  let met = |(at, fields): &&(String, Vec<&str>)| at == "finishFull" && fields.contains(&"met");
  assert!(in_one_go.iter().any(|left| met(&left)), "two panics meet in a plain collection: {in_one_go:?}");
  let other = in_one_go.iter().find(|(at, fields)| at != "finishFull" || !fields.contains(&"callerPanics"));
  assert_eq!(other, None, "a plain collection fails its owner whenever it leaves the model");
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_drop_one_by_one_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_drop_one_by_one_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_drop_one_by_one_mbt_rejects_each_broken_guard() {
  rejects_each_broken_guard(mode_of_the_run());
}

#[test]
fn std_drop_one_by_one_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn std_drop_one_by_one_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
fn a_broken_guard_leaves_the_cached_walks() {
  rejects_each_broken_guard(ReplayMode::Cache);
}
