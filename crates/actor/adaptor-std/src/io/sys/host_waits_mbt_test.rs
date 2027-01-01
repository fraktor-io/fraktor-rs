// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `std_io_kernel_queue_boundary.qnt` and its broken models.
//!
//! Every host plays the walks on [`Rules`], which takes each decision from `HostWaits`. An Apple host also plays
//! them on [`Queue`], which is the real `SocketSet` with a queue of the kernel. `kernel_queue_test.rs` drives it.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;
use std::time::Duration;

use fraktor_actor_domain::io::host::{HostAnswer, HostWaits, WaitChange, WaitSide};
use fraktor_actor_domain::io::Readiness;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Deserializer};
#[cfg(target_vendor = "apple")]
use socket2::Socket;

#[cfg(target_vendor = "apple")]
use crate::io::sys::SocketSet;

const SPEC: &str = "specs/boundary/std_io_kernel_queue_boundary.qnt";
const MODEL: &str = "std_io_kernel_queue_boundary";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);

/// The limit that each wait is given.
const LIMIT: Duration = Duration::from_secs(10);

const NOTHING: Readiness = Readiness { read: false, write: false };
const INPUT: Readiness = Readiness { read: true, write: false };
const OUTPUT: Readiness = Readiness { read: false, write: true };
const BOTH: Readiness = Readiness { read: true, write: true };

/// What the kernel does with the changes of one wait.
#[derive(Clone, Copy, Debug)]
pub(super) enum Kernel {
  /// It makes each change.
  Obeys,
  /// It has no memory for an addition to these sides.
  LacksMemory(Readiness),
  /// It has already forgotten what it is asked to remove.
  HasForgotten,
  /// It looks at the first changes only, as many as the number says.
  Answers(usize),
}

impl Kernel {
  /// The answer to `change` of `side`, which is the one at `place` among the changes of the wait.
  pub(super) const fn answer(self, place: usize, side: WaitSide, change: WaitChange) -> HostAnswer {
    match (self, change) {
      | (Self::LacksMemory(sides), WaitChange::Add) if has(sides, side) => HostAnswer::Refused,
      | (Self::HasForgotten, WaitChange::Remove) => HostAnswer::Refused,
      | (Self::Answers(number), _) if place >= number => HostAnswer::Missing,
      | _ => HostAnswer::Accepted,
    }
  }
}

const fn has(sides: Readiness, side: WaitSide) -> bool {
  match side {
    | WaitSide::Read => sides.read,
    | WaitSide::Write => sides.write,
  }
}

/// What a wait has found, and how long it was allowed to last.
pub(super) struct Waited {
  pub(super) told: Readiness,
  pub(super) limit: Duration,
}

/// What a group of sockets knows of its one socket, and what the kernel waits for.
pub(super) struct Group {
  pub(super) waits: HostWaits,
  pub(super) hosted: Readiness,
  pub(super) is_changed: bool,
}

/// A group with one socket, which always has room for output.
pub(super) trait Host {
  fn open() -> Self;
  fn ask(&mut self, waits: Readiness);
  fn peer_sends(&mut self);
  fn take_input(&mut self);
  fn wait(&mut self, kernel: Kernel, limit: Duration) -> Waited;
  fn group(&self) -> Group;
}

/// The decisions of `HostWaits` alone. The walk says what the kernel answers.
struct Rules {
  waits: HostWaits,
  hosted: Readiness,
  is_changed: bool,
  has_input: bool,
}

impl Host for Rules {
  fn open() -> Self {
    Self { waits: HostWaits::default(), hosted: NOTHING, is_changed: false, has_input: false }
  }

  fn ask(&mut self, waits: Readiness) {
    self.is_changed |= self.waits.ask(waits);
  }

  fn peer_sends(&mut self) {
    self.has_input = true;
  }

  fn take_input(&mut self) {
    self.has_input = false;
  }

  fn wait(&mut self, kernel: Kernel, limit: Duration) -> Waited {
    let changes = [WaitSide::Read, WaitSide::Write].map(|side| (side, self.waits.change(side)));
    self.is_changed = false;
    for (place, (side, change)) in changes.into_iter().filter(|(_, change)| *change != WaitChange::Keep).enumerate() {
      let answer = kernel.answer(place, side, change);
      if answer == HostAnswer::Accepted || kernel_had_nothing(change, answer) {
        *part(&mut self.hosted, side) = change == WaitChange::Add;
      }
      self.is_changed |= self.waits.answered(side, change, answer);
    }
    let told = Readiness { read: self.hosted.read && self.has_input, write: self.hosted.write };
    for side in [WaitSide::Read, WaitSide::Write] {
      if has(told, side) {
        self.waits.ready(side);
        *part(&mut self.hosted, side) = false;
      }
    }
    Waited { told, limit: HostWaits::longest(limit, self.is_changed) }
  }

  fn group(&self) -> Group {
    Group { waits: self.waits, hosted: self.hosted, is_changed: self.is_changed }
  }
}

fn kernel_had_nothing(change: WaitChange, answer: HostAnswer) -> bool {
  change == WaitChange::Remove && answer == HostAnswer::Refused
}

const fn part(sides: &mut Readiness, side: WaitSide) -> &mut bool {
  match side {
    | WaitSide::Read => &mut sides.read,
    | WaitSide::Write => &mut sides.write,
  }
}

/// The real group of an Apple host, with one end of a pair.
#[cfg(target_vendor = "apple")]
pub(super) struct Queue {
  pub(super) set: SocketSet,
  /// Keeps the group asleep, because the end of the waker wakes it.
  pub(super) _waker: Socket,
  pub(super) socket: Socket,
  pub(super) peer: Socket,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Limit {
  NotWaited,
  AsAsked,
  Retry,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Sides {
  input: bool,
  output: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  waits: Sides,
  held: Sides,
  hosted: Sides,
  is_changed: bool,
  told: Sides,
  limit: Limit,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Seen,
}

impl From<Readiness> for Sides {
  fn from(Readiness { read: input, write: output }: Readiness) -> Self {
    Self { input, output }
  }
}

impl Sides {
  const fn name(self) -> &'static str {
    match (self.input, self.output) {
      | (false, false) => "nothing",
      | (true, false) => "input",
      | (false, true) => "output",
      | (true, true) => "both",
    }
  }
}

impl Seen {
  fn of(group: &Group, waited: Option<&Waited>) -> Self {
    let limit = match waited.map(|waited| waited.limit) {
      | None => Limit::NotWaited,
      | Some(LIMIT) => Limit::AsAsked,
      | Some(HostWaits::RETRY) => Limit::Retry,
      | Some(other) => panic!("no wait lasts {other:?}"),
    };
    Self {
      waits: group.waits.waits.into(),
      held: group.waits.held.into(),
      hosted: group.hosted.into(),
      is_changed: group.is_changed,
      told: waited.map_or(NOTHING, |waited| waited.told).into(),
      limit,
    }
  }

  /// What the group and the kernel show, each with its name.
  fn fields(&self) -> [(&'static str, String); 6] {
    let Self { waits, held, hosted, is_changed, told, limit } = self;
    [
      ("waits", waits.name().to_owned()),
      ("held", held.name().to_owned()),
      ("hosted", hosted.name().to_owned()),
      ("changed", is_changed.to_string()),
      ("told", told.name().to_owned()),
      ("limit", format!("{limit:?}")),
    ]
  }
}

/// The first difference of each walk by the action that it came after: the field, its value in the model and its
/// value in the system.
type Differences = BTreeMap<String, BTreeSet<(&'static str, String, String)>>;

/// What the walks have shown.
#[derive(Debug, Default)]
struct Notes {
  steps: usize,
  taken: BTreeSet<String>,
  differences: Differences,
  walk: Vec<String>,
  /// Whether the walk has left the model. What comes after that says nothing.
  has_left: bool,
}

impl Notes {
  /// Notes the next step. Returns whether it has to be played.
  fn begin(&mut self, action: &str) -> bool {
    if action == "init" {
      self.has_left = false;
      self.walk.clear();
    }
    self.steps += 1;
    self.walk.push(action.to_owned());
    if !self.has_left {
      self.taken.insert(action.to_owned());
    }
    !self.has_left
  }

  fn compare(&mut self, model: &Seen, system: &Seen) {
    if self.has_left {
      return;
    }
    let action = self.walk.last().expect("a state comes after a step");
    for ((field, expected), (_, found)) in model.fields().into_iter().zip(system.fields()) {
      if expected != found {
        eprintln!("after {:?}: `{field}` is {expected} in the model and {found} in the system", self.walk);
        self.differences.entry(action.clone()).or_default().insert((field, expected, found));
        self.has_left = true;
      }
    }
  }
}

/// The state of the model, or that of the group with the notes on how the two compare.
#[derive(Debug)]
enum Side {
  Model(Seen),
  System(Seen, Rc<RefCell<Notes>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Modelled::deserialize(deserializer).map(|Modelled { state }| Self::Model(state))
  }
}

impl PartialEq for Side {
  /// Notes a difference, and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::System(system, notes)) | (Self::System(system, notes), Self::Model(model)) => {
        notes.borrow_mut().compare(model, system);
      },
      | _ => panic!("a state of the model is compared with one of the system"),
    }
    true
  }
}

/// Plays the walks of the model on a group.
struct Player<H> {
  host: H,
  waited: Option<Waited>,
  /// The broken step of the model, the only one that the group may leave it at.
  mutant: Option<String>,
  notes: Rc<RefCell<Notes>>,
}

impl<H: Host> Player<H> {
  fn play(&mut self, action: &str) {
    self.waited = None;
    let kernel = match action {
      | "init" => {
        self.host = H::open();
        return;
      },
      | "askNothing" => return self.host.ask(NOTHING),
      | "askInput" => return self.host.ask(INPUT),
      | "askOutput" => return self.host.ask(OUTPUT),
      | "askBoth" => return self.host.ask(BOTH),
      | "peerSends" => return self.host.peer_sends(),
      | "takeInput" => return self.host.take_input(),
      | "wait" | "mutantKeepWaiting" | "mutantTellAgain" => Kernel::Obeys,
      | "waitWithoutMemory" | "mutantForgetRefusal" | "mutantSleepOnRefusal" | "mutantBelieveRefusal" => {
        Kernel::LacksMemory(BOTH)
      },
      | "waitWithoutMemoryForInput" => Kernel::LacksMemory(INPUT),
      | "waitWithoutMemoryForOutput" => Kernel::LacksMemory(OUTPUT),
      | "waitForNothingToRemove" | "mutantRemoveAgain" => Kernel::HasForgotten,
      | "waitWithoutReceipts" | "mutantBelieveSilence" => Kernel::Answers(0),
      | "waitWithOneReceipt" => Kernel::Answers(1),
      | other => panic!("unexpected action {other}"),
    };
    self.waited = Some(self.host.wait(kernel, LIMIT));
  }
}

impl<H: Host> ReplayDriver for Player<H> {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    let mut notes = self.notes.borrow_mut();
    if notes.differences.keys().any(|left_at| Some(left_at) != self.mutant.as_ref()) {
      return Err(io::Error::other(format!("the group left the model: {:#?}", notes.differences)).into());
    }
    let is_played = notes.begin(action);
    drop(notes);
    if is_played {
      self.play(action);
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Side::System(Seen::of(&self.host.group(), self.waited.as_ref()), Rc::clone(&self.notes)))
  }
}

impl<H: Host> State<Player<H>> for Side {
  fn from_driver(driver: &Player<H>) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl<H: Host> Driver for Player<H> {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step` on `H`.
fn replay<H: Host>(step: &str, mode: ReplayMode) -> Notes {
  let mutant = step.strip_prefix("mutantStep").map(|name| format!("mutant{name}"));
  let notes = Rc::<RefCell<Notes>>::default();
  let driver = Player { host: H::open(), waited: None, mutant, notes: Rc::clone(&notes) };
  let (samples, steps) = WALKS;
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x3875".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let notes = notes.take();
  assert_eq!(notes.steps, samples * (steps + 1), "{step}: every step of every walk is replayed");
  notes
}

fn assert_matches_the_model<H: Host>(mode: ReplayMode) {
  let notes = replay::<H>("step", mode);
  assert!(notes.differences.is_empty(), "the group left the model: {:#?}", notes.differences);
  let actions = [
    "init",
    "askNothing",
    "askInput",
    "askOutput",
    "askBoth",
    "peerSends",
    "takeInput",
    "wait",
    "waitWithoutMemory",
    "waitWithoutMemoryForInput",
    "waitWithoutMemoryForOutput",
    "waitForNothingToRemove",
    "waitWithoutReceipts",
    "waitWithOneReceipt",
  ];
  assert_eq!(notes.taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The fields in which the group differs from a broken model: each with its value in the model and in the system.
type Found = &'static [(&'static str, &'static str, &'static str)];

/// The group leaves each broken model at the broken step and nowhere else.
fn assert_rejects_each_broken_model<H: Host>(mode: ReplayMode) {
  let broken: [(&str, Found); 7] = [
    ("mutantForgetRefusal", &[("changed", "false", "true"), ("limit", "AsAsked", "Retry")]),
    ("mutantSleepOnRefusal", &[("limit", "AsAsked", "Retry")]),
    ("mutantBelieveRefusal", &[("held", "input", "nothing")]),
    ("mutantKeepWaiting", &[("held", "input", "nothing"), ("hosted", "input", "nothing")]),
    ("mutantRemoveAgain", &[("held", "input", "nothing"), ("changed", "true", "false"), ("limit", "Retry", "AsAsked")]),
    (
      "mutantBelieveSilence",
      &[("held", "input", "nothing"), ("changed", "false", "true"), ("limit", "AsAsked", "Retry")],
    ),
    ("mutantTellAgain", &[("waits", "input", "nothing"), ("held", "input", "nothing")]),
  ];
  for (mutant, found) in broken {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let differences = replay::<H>(&step, mode).differences;
    let found = found.iter().map(|(field, model, system)| (*field, (*model).to_owned(), (*system).to_owned()));
    let expected = Differences::from([(mutant.to_owned(), found.collect())]);
    assert_eq!(differences, expected, "{step}: where the group leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_kernel_queue_matches_quint_spec() {
  assert_matches_the_model::<Rules>(mode_of_the_run());
  #[cfg(target_vendor = "apple")]
  assert_matches_the_model::<Queue>(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_kernel_queue_rejects_each_mutant() {
  assert_rejects_each_broken_model::<Rules>(mode_of_the_run());
  #[cfg(target_vendor = "apple")]
  assert_rejects_each_broken_model::<Queue>(mode_of_the_run());
}

#[test]
fn the_rules_match_the_cached_walks() {
  assert_matches_the_model::<Rules>(ReplayMode::Cache);
}

#[test]
fn the_rules_reject_each_cached_mutant() {
  assert_rejects_each_broken_model::<Rules>(ReplayMode::Cache);
}

#[cfg(target_vendor = "apple")]
#[test]
fn the_queue_of_the_kernel_matches_the_cached_walks() {
  assert_matches_the_model::<Queue>(ReplayMode::Cache);
}

#[cfg(target_vendor = "apple")]
#[test]
fn the_queue_of_the_kernel_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model::<Queue>(ReplayMode::Cache);
}
