// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Model-based tests that replay `../kernel/specs/interface/decompression_contract.qnt` against
//! `Decompression::gunzip` with the gzip reader of the standard adaptor via `quint-connect`.
//!
//! `gunzip` runs on a thread of its own, and each step of a walk lets it do one read of a real gzip stream.

mod support {
  mod gzip;

  pub(super) use gzip::gzip;
}

use core::result;
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread::{self, JoinHandle},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::MinizGzipInflater;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  serialization::{Decompression, SerializationError, SerializationErrorKind, SerializationSettings},
};
use fraktor_actor_port::compression::{GzipInflater, InflateError};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use support::gzip;

const SPEC: &str = "../kernel/specs/interface/decompression_contract.qnt";
const SEED: &str = "0x65";
const SAMPLES: usize = 100;
const STEPS: usize = 6;

/// `BufferSize` of `Decompression.scala:35`.
const BUFFER_SIZE: usize = 4096;
const HEADER: usize = 10;
const TRAILER: usize = 8;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  Unset,
  Bytes(i64),
}

impl Setting {
  /// What `gunzip` gets from an actor system with this setting.
  fn maximum(self) -> i64 {
    let settings = SerializationSettings::default();
    let settings = match self {
      | Self::Unset => settings,
      | Self::Bytes(bytes) => settings.with_max_decompressed_size(bytes),
    };
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let system = ActorSystem::with_setup("Decompression", Arc::new(ChannelBoundary::new()), setup);
    Decompression::max_decompressed_size(&system)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Damage {
  Intact,
  WrongMagic,
  WrongMethod,
  CutHeader,
  CutData,
  WrongChecksum,
  WrongLength,
  CutTrailer,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Member {
  size: usize,
  damage: Damage,
}

impl Member {
  fn payload(self) -> Vec<u8> {
    (0..self.size).map(|index| (index % 251) as u8).collect()
  }

  fn stream(self) -> Vec<u8> {
    let payload = self.payload();
    let mut stream = gzip(&payload);
    let length = stream.len();
    match self.damage {
      | Damage::Intact => {},
      | Damage::WrongMagic => stream[1] = 0,
      | Damage::WrongMethod => stream[2] = 7,
      | Damage::CutHeader => stream.truncate(HEADER - 1),
      | Damage::CutData => {
        // Blocks that hold the payload as it is, without a last one.
        stream.truncate(HEADER);
        for block in payload.chunks(usize::from(u16::MAX)) {
          let size = block.len() as u16;
          stream.push(0);
          stream.extend(size.to_le_bytes());
          stream.extend((!size).to_le_bytes());
          stream.extend(block);
        }
      },
      | Damage::WrongChecksum => stream[length - TRAILER] ^= 1,
      | Damage::WrongLength => stream[length - 1] ^= 1,
      | Damage::CutTrailer => stream.truncate(length - 1),
    }
    stream
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Rest {
  Nothing,
  Garbage,
  Another(Member),
}

impl Rest {
  /// The bytes behind `first`. Nothing comes behind bytes that end too early.
  fn stream(self, first: Member) -> Vec<u8> {
    if matches!(first.damage, Damage::CutHeader | Damage::CutData | Damage::CutTrailer) {
      return Vec::new();
    }
    match self {
      | Self::Nothing => Vec::new(),
      | Self::Garbage => b"these bytes begin no gzip member".to_vec(),
      | Self::Another(member) => member.stream(),
    }
  }

  fn payload(self) -> Vec<u8> {
    match self {
      | Self::Nothing | Self::Garbage => Vec::new(),
      | Self::Another(member) => member.payload(),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Cause {
  NotGzip,
  UnsupportedMethod,
  CorruptTrailer,
  EndOfStream,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  #[default]
  Reading,
  Whole,
  TooLarge,
  Broken(Cause),
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct ModelState {
  max: i64,
  total: usize,
  outcome: Outcome,
}

#[derive(Deserialize)]
struct Seen {
  state: ModelState,
}

/// What `gunzip` does next. `given` counts the bytes that its reads got.
enum Event {
  Reads { given: usize },
  Returns { given: usize, result: result::Result<Vec<u8>, SerializationError> },
}

/// The real gzip reader, which waits before each read to be told how many bytes the stream has ready.
struct PacedInflater<'a> {
  stream: MinizGzipInflater<'a>,
  /// How many bytes the payload has at the end of each member. No read crosses one.
  ends: [usize; 2],
  given: usize,
  events: Sender<Event>,
  ready: Receiver<usize>,
}

impl GzipInflater for PacedInflater<'_> {
  fn read(&mut self, buffer: &mut [u8]) -> result::Result<usize, InflateError> {
    assert_eq!(buffer.len(), BUFFER_SIZE);
    self.events.send(Event::Reads { given: self.given }).expect("the driver listens");
    // The walk may end before the payload does.
    let ready = self.ready.recv().map_err(|_| InflateError::Truncated)?;
    let left = self.ends.iter().find(|end| **end > self.given).map_or(ready, |end| end - self.given);
    let wanted = ready.min(left);
    let mut length = 0;
    while length < wanted {
      let read = self.stream.read(&mut buffer[length..wanted])?;
      if read == 0 {
        break;
      }
      length += read;
    }
    self.given += length;
    Ok(length)
  }
}

/// A call of `gunzip` that is under way.
struct Call {
  events: Receiver<Event>,
  ready: Option<Sender<usize>>,
  thread: Option<JoinHandle<()>>,
}

impl Call {
  fn start(max: i64, first: Member, rest: Rest) -> Self {
    let (events, listener) = channel();
    let (ready, waiting) = channel();
    let thread = thread::spawn(move || {
      let stream = [first.stream(), rest.stream(first)].concat();
      let stream = MinizGzipInflater::new(&stream);
      let ends = [first.size, first.size + rest.payload().len()];
      let mut inflater = PacedInflater { stream, ends, given: 0, events: events.clone(), ready: waiting };
      let result = Decompression::gunzip(&mut inflater, max);
      // The driver is gone when the walk has ended.
      drop(events.send(Event::Returns { given: inflater.given, result }));
    });
    Self { events: listener, ready: Some(ready), thread: Some(thread) }
  }

  fn next(&self) -> Event {
    self.events.recv().expect("gunzip reads or returns")
  }

  fn read(&self, ready: usize) -> Event {
    self.ready.as_ref().expect("the call goes on").send(ready).expect("gunzip waits for bytes");
    self.next()
  }
}

impl Drop for Call {
  fn drop(&mut self) {
    self.ready = None;
    if let Some(thread) = self.thread.take() {
      let ended = thread.join();
      assert!(ended.is_ok() || thread::panicking(), "gunzip panicked");
    }
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  field: &'static str,
}

#[derive(Debug, Default)]
struct Walks {
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

/// What the real call shows after a step.
#[derive(Clone, Copy, Debug, Default)]
struct Shown {
  max: i64,
  total: usize,
  outcome: Outcome,
}

impl Walks {
  fn compare(&mut self, model: &ModelState, real: &Shown) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    self.compared.insert(format!("{:?}", model.outcome));
    let fields = [
      ("max", model.max != real.max),
      ("outcome", model.outcome != real.outcome),
      ("total", model.total != real.total),
    ];
    if let Some((field, _)) = fields.into_iter().find(|(_, differs)| *differs) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(ModelState),
  Real(Shown, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Seen::deserialize(deserializer).map(|seen| Self::Model(seen.state))
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

#[derive(Default)]
struct DecompressionDriver {
  maxima: BTreeMap<Setting, i64>,
  payload: Vec<u8>,
  call: Option<Call>,
  shown: Shown,
  walks: Rc<RefCell<Walks>>,
}

impl DecompressionDriver {
  fn start(&mut self, setting: Setting, first: Member, rest: Rest) {
    let max = *self.maxima.entry(setting).or_insert_with(|| setting.maximum());
    self.payload = [first.payload(), rest.payload()].concat();
    self.shown = Shown { max, ..Shown::default() };
    let call = Call::start(max, first, rest);
    self.show(call.next());
    self.call = Some(call);
  }

  fn read(&mut self, ready: usize) {
    let event = self.call.as_ref().expect("a walk starts with a call").read(ready);
    self.show(event);
  }

  fn show(&mut self, event: Event) {
    let (given, outcome) = match event {
      | Event::Reads { given } => (given, Outcome::Reading),
      | Event::Returns { given, result } => (given, self.outcome(given, result)),
    };
    self.shown = Shown { total: given, outcome, ..self.shown };
  }

  fn outcome(&self, given: usize, result: result::Result<Vec<u8>, SerializationError>) -> Outcome {
    let error = match result {
      | Ok(payload) => {
        assert!(payload == self.payload[..given], "the payload is what the reads gave");
        return Outcome::Whole;
      },
      | Err(error) => error,
    };
    if error.kind() == SerializationErrorKind::NotSerializable {
      let expected = format!(
        "Compressed message expands to more than the maximum decompressed size of [{}] bytes. Configure with \
         'pekko.serialization.max-decompressed-size'.",
        self.shown.max
      );
      assert_eq!(error.message(), expected);
      return Outcome::TooLarge;
    }
    assert_eq!(error.kind(), SerializationErrorKind::Other);
    let causes = [
      (InflateError::NotGzip, Cause::NotGzip),
      (InflateError::UnsupportedMethod, Cause::UnsupportedMethod),
      (InflateError::CorruptTrailer, Cause::CorruptTrailer),
      (InflateError::Truncated, Cause::EndOfStream),
    ];
    let cause = causes.into_iter().find(|(told, _)| told.to_string() == error.message());
    Outcome::Broken(cause.unwrap_or_else(|| panic!("no cause of the model: {error}")).1)
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("pick `{name}`: {error}"))
}

impl State<DecompressionDriver> for Side {
  fn from_driver(driver: &DecompressionDriver) -> Result<Self> {
    Ok(Self::Real(driver.shown, Rc::clone(&driver.walks)))
  }
}

impl ReplayDriver for DecompressionDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.walks.borrow_mut().action = action.to_owned();
    if action.starts_with("init") {
      self.walks.borrow_mut().diverged = false;
      let first = Member { size: pick(step, "expanded"), damage: pick(step, "damage") };
      self.start(pick(step, "setting"), first, pick(step, "rest"));
      return Ok(());
    }
    if self.walks.borrow().diverged {
      return Ok(());
    }
    match action {
      | "read" => self.read(pick(step, "chunk")),
      | "settled" => {},
      | mutant if mutant.starts_with("mutant") => self.read(BUFFER_SIZE),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DecompressionDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn mode_from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// Plays the walks of the model that start with `init` and take `step`.
fn replay(init: &str, step: &str, mode: ReplayMode) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = DecompressionDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: format!("decompression {init} {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("decompression_contract".to_owned()),
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if mode == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init}, {step} stopped the replay: {error:#}"));
  walks.take()
}

fn assert_matches_the_model(mode: ReplayMode) {
  let mut compared = BTreeSet::new();
  for init in ["init", "initIntact", "initFollowed"] {
    let walks = replay(init, "step", mode);
    assert!(walks.found.is_empty(), "{init}: gunzip diverged from the model: {:#?}", walks.found.first());
    compared.extend(walks.compared);
  }
  let reached = [
    "read",
    "Whole",
    "TooLarge",
    "Broken(NotGzip)",
    "Broken(UnsupportedMethod)",
    "Broken(CorruptTrailer)",
    "Broken(EndOfStream)",
  ];
  for reached in reached {
    assert!(compared.contains(reached), "no walk reached `{reached}`: {compared:?}");
  }
}

/// Where the walks with a mutant start, their steps, the action that breaks the rule, and the field that shows it.
const MUTANTS: [(&str, &str, (&str, &str)); 9] = [
  ("initIntact", "mutantStepExactLimitFails", ("mutantExactLimitFails", "outcome")),
  ("initIntact", "mutantStepOneMorePasses", ("mutantOneMorePasses", "outcome")),
  ("initIntact", "mutantStepReadsOn", ("mutantReadsOn", "outcome")),
  ("initIntact", "mutantStepUnboundedRead", ("mutantUnboundedRead", "total")),
  ("initDamaged", "mutantStepIgnoresMagic", ("mutantIgnoresMagic", "outcome")),
  ("initDamaged", "mutantStepIgnoresChecksum", ("mutantIgnoresChecksum", "outcome")),
  ("initDamaged", "mutantStepIgnoresLength", ("mutantIgnoresLength", "outcome")),
  ("initGarbage", "mutantStepRejectsGarbage", ("mutantRejectsGarbage", "outcome")),
  ("initFollowed", "mutantStepStopsAfterFirst", ("mutantStopsAfterFirst", "outcome")),
];

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (init, step, expected) in MUTANTS {
    let found = replay(init, step, mode).found;
    assert!(!found.is_empty(), "{step}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        (divergence.action.as_str(), divergence.field),
        expected,
        "{step}: expected divergence at {expected:?}, got ({}, {})",
        divergence.action,
        divergence.field
      );
    }
  }
}

#[test]
fn gunzip_follows_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn gunzip_differs_from_each_mutant_in_the_cached_walks() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn decompression_mbt() {
  assert_matches_the_model(mode_from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn decompression_mbt_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_from_env());
}
