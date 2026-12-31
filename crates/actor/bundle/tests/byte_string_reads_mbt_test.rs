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

//! Replays `byte_string_reads_contract.qnt` on real byte strings (#3040): the six reads of a number
//! from a whole array, a slice of one, and several fragments.
//!
//! The negative controls are three broken models that the byte strings have to leave: a bound that is
//! one byte too loose, one that is one byte too tight, and an end that wraps around.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../domain/specs/interface/byte_string_reads_contract.qnt";
const MODEL: &str = "byte_string_reads_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (30, 40);
/// The largest offset of the model, `Int.MaxValue`. It stands for `usize::MAX` here.
const LARGEST_OFFSET: i64 = i32::MAX as i64;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Width {
  #[serde(rename = "ShortRead")]
  Short,
  #[serde(rename = "IntRead")]
  Int,
  #[serde(rename = "LongRead")]
  Long,
}

impl Width {
  const ALL: [Self; 3] = [Self::Short, Self::Int, Self::Long];

  /// Returns the bytes at `offset`, read in big-endian and in little-endian order.
  fn read(self, bytes: &ByteString, offset: usize) -> [Option<Vec<u8>>; 2] {
    match self {
      | Self::Short => [
        bytes.read_short_be(offset).ok().map(|value| value.to_be_bytes().to_vec()),
        bytes.read_short_le(offset).ok().map(|value| value.to_le_bytes().to_vec()),
      ],
      | Self::Int => [
        bytes.read_int_be(offset).ok().map(|value| value.to_be_bytes().to_vec()),
        bytes.read_int_le(offset).ok().map(|value| value.to_le_bytes().to_vec()),
      ],
      | Self::Long => [
        bytes.read_long_be(offset).ok().map(|value| value.to_be_bytes().to_vec()),
        bytes.read_long_le(offset).ok().map(|value| value.to_le_bytes().to_vec()),
      ],
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Layout {
  Whole,
  Slice,
  Fragments,
}

impl Layout {
  const ALL: [Self; 3] = [Self::Whole, Self::Slice, Self::Fragments];

  /// Builds a byte string whose byte at each index is the index.
  fn build(self, len: u8) -> ByteString {
    let content: Vec<u8> = (0..len).collect();
    match self {
      | Self::Whole => ByteString::from(content),
      | Self::Slice => ByteString::from([&[0xEE][..], &content, &[0xEE]].concat()).drop(1).drop_right(1),
      | Self::Fragments => content
        .chunks(3)
        .map(|chunk| ByteString::from(chunk.to_vec()))
        .fold(ByteString::empty(), |bytes, chunk| bytes.concat(&chunk)),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotRead,
  ValueAt(i64),
  OutOfBounds,
}

#[derive(Debug, Deserialize)]
struct Shown {
  answer: Answer,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Shown,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("answer", format!("{:?}", self.state.answer))]
  }
}

/// Where a read lies.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Place {
  EndsBeforeTheEnd,
  EndsAtTheEnd,
  PassesTheEndByOne,
  PassesTheEnd,
  AtTheLargestOffset,
}

impl Place {
  const ALL: [Self; 5] =
    [Self::EndsBeforeTheEnd, Self::EndsAtTheEnd, Self::PassesTheEndByOne, Self::PassesTheEnd, Self::AtTheLargestOffset];

  fn of(len: i64, offset: i64, size: i64) -> Self {
    match offset + size - len {
      | _ if offset == LARGEST_OFFSET => Self::AtTheLargestOffset,
      | 0 => Self::EndsAtTheEnd,
      | 1 => Self::PassesTheEndByOne,
      | past if past < 0 => Self::EndsBeforeTheEnd,
      | _ => Self::PassesTheEnd,
    }
  }
}

type Reads = BTreeSet<(Width, Place)>;
type Layouts = BTreeSet<Layout>;

struct ByteStringReads {
  answer: Answer,
  trail: Rc<RefCell<Trail>>,
  seen: Rc<RefCell<(Reads, Layouts)>>,
}

impl ByteStringReads {
  fn read(&mut self, layout: Layout, len: u8, width: Width, offset: i64) {
    let from_the_largest = LARGEST_OFFSET - offset;
    let real_offset = if from_the_largest <= 1 {
      usize::MAX - usize::try_from(from_the_largest).expect("one of the two largest offsets")
    } else {
      usize::try_from(offset).expect("an offset that is not negative")
    };
    let bytes = layout.build(len);
    let [big, little] = width.read(&bytes, real_offset);
    assert_eq!(big, little, "both byte orders read the same bytes");
    self.answer = big.map_or(Answer::OutOfBounds, |read| {
      let first = read[0];
      assert!(read.iter().copied().eq(first..first + read.len() as u8), "the bytes read are neighbours: {read:?}");
      let size = i64::try_from(read.len()).expect("at most 8 bytes");
      assert_eq!(size, width_size(width), "the read gives as many bytes as its number has");
      Answer::ValueAt(i64::from(first))
    });
    let mut seen = self.seen.borrow_mut();
    seen.0.insert((width, Place::of(i64::from(len), offset, width_size(width))));
    seen.1.insert(layout);
  }
}

fn width_size(width: Width) -> i64 {
  match width {
    | Width::Short => 2,
    | Width::Int => 4,
    | Width::Long => 8,
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for ByteStringReads {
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
      | "init" => self.answer = Answer::NotRead,
      | "step" | "read" | "mutantLooseBound" | "mutantTightBound" | "mutantWrappedEnd" => {
        self.read(pick(step, "layout")?, pick(step, "len")?, pick(step, "width")?, pick(step, "offset")?);
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(Observed { state: Shown { answer: self.answer } }, &self.trail))
  }
}

impl State<ByteStringReads> for Compared<Observed> {
  fn from_driver(driver: &ByteStringReads) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ByteStringReads {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the reads and the layouts that were seen, and where the byte
/// strings leave the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> ((Reads, Layouts), Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let seen = Rc::<RefCell<(Reads, Layouts)>>::default();
  let driver = ByteStringReads { answer: Answer::NotRead, trail: Rc::clone(&trail), seen: Rc::clone(&seen) };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x3040".to_string(),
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
  let ((reads, layouts), differences) = replay("step", WALKS, mode);
  assert!(differences.is_empty(), "the byte strings left the model: {differences:#?}");
  let every_read = Width::ALL.into_iter().flat_map(|width| Place::ALL.map(|place| (width, place)));
  assert_eq!(reads, every_read.collect(), "each number at each place");
  assert_eq!(layouts, Layout::ALL.into(), "each layout");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The byte strings leave each broken model at its own step, for every number.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let error = "OutOfBounds";
  let broken: [(&str, Ways<'_>); 3] = [
    (
      "mutantLooseBound",
      &[&[("answer", "ValueAt(1)", error)], &[("answer", "ValueAt(5)", error)], &[("answer", "ValueAt(7)", error)]],
    ),
    (
      "mutantTightBound",
      &[&[("answer", error, "ValueAt(0)")], &[("answer", error, "ValueAt(4)")], &[("answer", error, "ValueAt(6)")]],
    ),
    ("mutantWrappedEnd", &[&[("answer", "ValueAt(2147483647)", error)]]),
  ];
  for (step, found) in broken {
    let ((reads, _), differences) = replay(step, (WALKS.0, 1), mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(step, found)).collect();
    assert_eq!(differences, expected, "{step}: the action, the field and both answers");
    assert_eq!(reads.len(), Width::ALL.len(), "{step}: every number is read");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn byte_string_reads_match_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn byte_string_reads_reject_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn byte_string_reads_match_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn byte_string_reads_reject_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
