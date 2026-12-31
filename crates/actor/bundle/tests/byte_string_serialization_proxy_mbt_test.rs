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

//! Replays `byte_string_serialization_proxy_contract.qnt` on real byte strings (#68): inputs that are
//! read, and byte strings that are written and read back.
//!
//! The negative controls are nine broken models that the byte strings have to leave. Each of them
//! accepts, refuses, loses or joins something that Pekko does not.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::bytes::byte_string::{ByteString, SerializationProxyError};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/byte_string_serialization_proxy_contract.qnt";
const MODEL: &str = "byte_string_serialization_proxy_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (30, 40);
/// The byte around the content of a fragment and behind the last one. No fragment holds it.
const OUTSIDE: u8 = 0xEE;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotRead,
  InvalidIdentity,
  EndOfStream,
  NegativeLength,
  EmptyFirstFragment,
  Restored,
}

impl Answer {
  const READ: [Self; 5] =
    [Self::InvalidIdentity, Self::EndOfStream, Self::NegativeLength, Self::EmptyFirstFragment, Self::Restored];

  fn of(error: SerializationProxyError) -> Self {
    match error {
      | SerializationProxyError::InvalidIdentity(_) => Self::InvalidIdentity,
      | SerializationProxyError::EndOfStream => Self::EndOfStream,
      | SerializationProxyError::NegativeLength(_) => Self::NegativeLength,
      | SerializationProxyError::EmptyFirstPart => Self::EmptyFirstFragment,
      | SerializationProxyError::LengthOverflow(length) => panic!("reading never writes a length: {length}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Shown {
  identity: i64,
  input_size: usize,
  fragments: usize,
  bytes: usize,
  answer: Answer,
}

impl Shown {
  const INITIAL: Self = Self { identity: 0, input_size: 0, fragments: 0, bytes: 0, answer: Answer::NotRead };

  /// Reads `input` with the real reader. The bytes of its fragments are counted up from 1.
  fn reading(input: &[u8], identity: i64) -> Self {
    let read = ByteString::from_serialized_bytes(input);
    let value = read.as_ref().map_or_else(|_| ByteString::empty(), ByteString::clone);
    assert_eq!(value.to_vec(), counted(1, value.len()), "only bytes of the fragments, in their order");
    Self {
      identity,
      input_size: input.len(),
      fragments: fragment_lengths(&value).len(),
      bytes: value.len(),
      answer: read.map_or_else(Answer::of, |_| Answer::Restored),
    }
  }
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Shown,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Shown { identity, input_size, fragments, bytes, answer } = self.state;
    vec![
      ("identity", identity.to_string()),
      ("inputSize", input_size.to_string()),
      ("fragments", fragments.to_string()),
      ("bytes", bytes.to_string()),
      ("answer", format!("{answer:?}")),
    ]
  }
}

/// `length` bytes, counted up from `first`.
fn counted(first: usize, length: usize) -> Vec<u8> {
  (first..first + length).map(|byte| u8::try_from(byte).expect("a short byte string")).collect()
}

fn fragment_lengths(value: &ByteString) -> Vec<usize> {
  value.as_non_empty_byte_slices().map(<[u8]>::len).collect()
}

/// Lays out the input that the model describes, cut or filled up to `size` bytes.
fn input(identity: i64, count: i32, lengths: [i32; 3], size: usize) -> Vec<u8> {
  let mut input = i8::try_from(identity).expect("an identity is a `Byte`").to_be_bytes().to_vec();
  let named = match identity {
    | 2 => {
      input.extend(count.to_be_bytes());
      usize::try_from(count).unwrap_or(0)
    },
    | 3 => 2,
    | _ => 1,
  };
  let mut first = 1;
  for length in lengths.into_iter().take(named) {
    input.extend(length.to_be_bytes());
    // Of a length that no input holds, only what may be there is laid out.
    let held = usize::try_from(length).unwrap_or(0).min(size);
    input.extend(counted(first, held));
    first += held;
  }
  input.resize(size, OUTSIDE);
  input
}

/// Builds a byte string of fragments with these lengths, each a whole array or a part of one.
fn built(is_whole_array: bool, lengths: [usize; 3]) -> ByteString {
  let mut first = 1;
  lengths.into_iter().fold(ByteString::empty(), |bytes, length| {
    let content = counted(first, length);
    first += length;
    let fragment = if is_whole_array {
      ByteString::from(content)
    } else {
      ByteString::from([&[OUTSIDE][..], &content, &[OUTSIDE]].concat()).drop(1).drop_right(1)
    };
    bytes.concat(&fragment)
  })
}

/// The answers to the inputs, and the identities that were written.
type Seen = (BTreeSet<Answer>, BTreeSet<i64>);

struct SerializationProxy {
  shown: Shown,
  trail: Rc<RefCell<Trail>>,
  seen: Rc<RefCell<Seen>>,
}

impl SerializationProxy {
  fn read(&mut self, identity: i64, count: i32, lengths: [i32; 3], size: usize) {
    self.shown = Shown::reading(&input(identity, count, lengths, size), identity);
    self.seen.borrow_mut().0.insert(self.shown.answer);
  }

  fn round_trip(&mut self, is_whole_array: bool, lengths: [usize; 3]) {
    let original = built(is_whole_array, lengths);
    let written = original.to_serialized_bytes().expect("short fragments");
    let identity = i64::from(i8::from_be_bytes([written[0]]));
    self.shown = Shown::reading(&written, identity);
    let restored = ByteString::from_serialized_bytes(&written).expect("what was written can be read");
    assert_eq!(restored, original, "a round trip keeps the bytes");
    assert_eq!(fragment_lengths(&restored), fragment_lengths(&original), "a round trip keeps the fragments");
    self.seen.borrow_mut().1.insert(identity);
  }

  fn step_of_the_model(&mut self, step: &dyn StepView) -> ReplayResult {
    if step.nondet_pick("identity").is_some() {
      let lengths = [pick(step, "first")?, pick(step, "second")?, pick(step, "third")?];
      self.read(pick(step, "identity")?, pick(step, "count")?, lengths, pick(step, "inputSize")?);
    } else {
      let lengths = [pick(step, "first")?, pick(step, "second")?, pick(step, "third")?];
      self.round_trip(pick(step, "isWholeArray")?, lengths);
    }
    Ok(())
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for SerializationProxy {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.shown = Shown::INITIAL,
      | "step" | "read" | "readAny" | "readThreeFragments" | "roundTrip" | "roundTripAny" => {
        self.step_of_the_model(step)?;
      },
      | "mutantUnknownIdentity" => self.read(pick(step, "identity")?, 0, [2, 0, 0], 7),
      | "mutantNegativeLength" => self.read(pick(step, "identity")?, 0, [-1, 0, 0], 7),
      | "mutantLengthPastTheEnd" => self.read(1, 0, [pick(step, "first")?, 0, 0], 6),
      | "mutantEmptyFirstFragment" => self.read(2, 3, [0, pick(step, "second")?, 1], 25),
      | "mutantEmptyLaterFragment" => self.read(2, 3, [1, 0, pick(step, "third")?], 25),
      | "mutantLeftOverByteRead" | "mutantLeftOverByteRefused" => self.read(pick(step, "identity")?, 0, [2, 0, 0], 8),
      | "mutantLostByte" | "mutantJoinedFragments" => self.step_of_the_model(step)?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(Observed { state: self.shown }, &self.trail))
  }
}

impl State<SerializationProxy> for Compared<Observed> {
  fn from_driver(driver: &SerializationProxy) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SerializationProxy {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns what was seen, and where the byte strings leave the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Seen, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let seen = Rc::<RefCell<Seen>>::default();
  let driver = SerializationProxy { shown: Shown::INITIAL, trail: Rc::clone(&trail), seen: Rc::clone(&seen) };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x68".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (taken, differences) = trail.borrow().outcome();
  assert_eq!(taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (seen.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let ((answers, identities), differences) = replay("step", WALKS, mode);
  assert!(differences.is_empty(), "the byte strings left the model: {differences:#?}");
  assert_eq!(answers, Answer::READ.into(), "each answer to an input");
  assert_eq!(identities, BTreeSet::from([0, 1, 2, 3]), "each representation is written");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The byte strings leave each broken model at its own step, in exactly these fields.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let restored = "Restored";
  let broken: [(&str, Ways<'_>); 9] = [
    (
      "mutantUnknownIdentity",
      &[&[("fragments", "1", "0"), ("bytes", "2", "0"), ("answer", restored, "InvalidIdentity")]],
    ),
    ("mutantNegativeLength", &[&[("answer", restored, "NegativeLength")]]),
    ("mutantLengthPastTheEnd", &[&[("fragments", "1", "0"), ("bytes", "1", "0"), ("answer", restored, "EndOfStream")]]),
    (
      "mutantEmptyFirstFragment",
      &[
        &[("answer", "Restored", "EmptyFirstFragment"), ("bytes", "2", "0"), ("fragments", "2", "0")],
        &[("answer", "Restored", "EmptyFirstFragment"), ("bytes", "3", "0"), ("fragments", "2", "0")],
      ],
    ),
    (
      "mutantEmptyLaterFragment",
      &[
        &[("answer", "EmptyFirstFragment", "Restored"), ("bytes", "0", "1"), ("fragments", "0", "1")],
        &[("answer", "EmptyFirstFragment", "Restored"), ("bytes", "0", "2"), ("fragments", "0", "2")],
      ],
    ),
    ("mutantLeftOverByteRead", &[&[("bytes", "3", "2")]]),
    (
      "mutantLeftOverByteRefused",
      &[&[("fragments", "0", "1"), ("bytes", "0", "2"), ("answer", "EndOfStream", restored)]],
    ),
    ("mutantLostByte", &[&[("bytes", "4", "5")]]),
    ("mutantJoinedFragments", &[&[("fragments", "1", "3")]]),
  ];
  for (step, found) in broken {
    let (_, differences) = replay(step, (WALKS.0, 1), mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(step, found)).collect();
    assert_eq!(differences, expected, "{step}: the action, the field and both answers");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn byte_string_serialization_proxy_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn byte_string_serialization_proxy_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn byte_string_serialization_proxy_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn byte_string_serialization_proxy_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
