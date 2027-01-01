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

//! Replays `specs/interface/fanout_ring_buffer_contract.qnt` on [`BufferFactory`], [`FixedSizeBuffer`], and
//! [`ResizableMultiReaderRingBuffer`].

use std::collections::BTreeMap;

use fraktor_stream_domain::buffer::BufferAllocationKind;
use fraktor_stream_kernel::kernel::buffer::{
  BufferFactory, FixedSizeBuffer, ResizableMultiReaderRingBuffer, RingCursor, StreamBuffer,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/interface/fanout_ring_buffer_contract.qnt";
const CACHE: &str = "fanout_ring_buffer_contract";

const INT_MAX: u64 = i32::MAX as u64;
const MODULO_SIZE: usize = 3;

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("theSizeSelectsTheBufferTest", 8),
  ("theFixedBufferPassesTheLargestIndexTest", 9),
  ("ringBufferGrowCursorAndRebaseTest", 16),
  ("ringBufferRejectsWriteWhenFullTest", 8),
];

const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantSmallSizesObeyTheLimitTest",
    r#"step 1 SelectBufferKind.chosen: expected {"tag":"Bounded"}, got {"tag":"PowerOfTwoFixed"}"#,
  ),
  (
    "mutantZeroSizeIsAcceptedTest",
    r#"step 1 SelectZeroSizeBuffer.chosen: expected {"tag":"PowerOfTwoFixed"}, got {"tag":"Rejected"}"#,
  ),
  (
    "mutantAFullBufferTakesMoreTest",
    r#"step 5 BufWriteRejectedFull.answer: expected {"tag":"Took"}, got {"tag":"Refused"}"#,
  ),
  (
    "mutantGrowthForgetsTheCursorsTest",
    r#"step 5 BufWrite.first: expected {"at":1,"present":true}, got {"at":0,"present":true}"#,
  ),
  (
    "mutantTheShiftIgnoresTheSizeTest",
    r#"step 5 BufModuloRebase.answer: expected {"tag":"Gave","value":1}, got {"tag":"Gave","value":2}"#,
  ),
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Who {
  First,
  Second,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Choice {
  NotAsked,
  Rejected,
  PowerOfTwoFixed,
  ModuloFixed,
  Bounded,
}

/// What the last step has answered.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  Nothing,
  Took,
  Refused,
  Gave(u32),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Cursor {
  present: bool,
  at: u64,
}

impl RingCursor for Cursor {
  fn cursor(&self) -> u64 {
    self.at
  }

  fn set_cursor(&mut self, index: u64) {
    self.at = index;
  }
}

/// The part of the state of the spec that the buffers show.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  chosen: Choice,
  answer: Answer,
  fixed_taken: u32,
  fixed_given: u32,
  capacity: usize,
  write_ix: u64,
  read_ix: u64,
  first: Cursor,
  second: Cursor,
  taken: u32,
  freed: u32,
  first_passed: u32,
  second_passed: u32,
}

struct Buffers {
  chosen: Choice,
  answer: Answer,
  ring: ResizableMultiReaderRingBuffer<u32>,
  readers: BTreeMap<Who, Cursor>,
  /// The number of elements that the ring buffer has taken, which is also the last one.
  taken: u32,
  fixed: FixedSizeBuffer<u32>,
  fixed_taken: u32,
}

impl Default for Buffers {
  fn default() -> Self {
    let mut fixed = FixedSizeBuffer::new(MODULO_SIZE).expect("a size");
    fixed.advance_indices_for_wrap_test(INT_MAX);
    Self {
      chosen: Choice::NotAsked,
      answer: Answer::Nothing,
      ring: ResizableMultiReaderRingBuffer::new(2, 4).expect("powers of two"),
      readers: BTreeMap::from([(Who::First, Cursor { present: true, at: 0 })]),
      taken: 0,
      fixed,
      fixed_taken: 0,
    }
  }
}

impl Buffers {
  fn select(&mut self, size: u32, max_fixed: u32) {
    self.chosen = match BufferFactory::create::<u32>(size, max_fixed).map(|buffer| buffer.allocation_kind()) {
      | Err(_) => Choice::Rejected,
      | Ok(BufferAllocationKind::PowerOfTwoFixed) => Choice::PowerOfTwoFixed,
      | Ok(BufferAllocationKind::ModuloFixed) => Choice::ModuloFixed,
      | Ok(BufferAllocationKind::Bounded) => Choice::Bounded,
    };
  }

  fn write(&mut self) {
    self.answer = if self.ring.write(self.taken + 1, &mut self.readers) {
      self.taken += 1;
      Answer::Took
    } else {
      Answer::Refused
    };
  }

  fn add(&mut self, who: Who) {
    let mut cursor = Cursor { present: true, at: 0 };
    self.ring.init_cursor(&mut cursor);
    self.readers.insert(who, cursor);
  }

  fn remove(&mut self, who: Who) {
    let removed = self.readers.remove(&who).expect("a present reader");
    self.ring.on_cursor_removed(&removed, &mut self.readers);
  }

  fn dequeue(&mut self) {
    self.answer = Answer::Gave(self.fixed.dequeue().expect("an element"));
  }
}

impl ReplayDriver for Buffers {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.answer = Answer::Nothing;
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "SelectBufferKind" => self.select(pick(step, "size"), pick(step, "maxFixed")),
      | "SelectZeroSizeBuffer" => self.select(0, 128),
      | "BufWrite" | "BufWriteRejectedFull" => self.write(),
      | "BufAddCursor" => self.add(pick(step, "who")),
      | "BufRead" => {
        let element = self.ring.read(pick(step, "who"), &mut self.readers).expect("an unread element");
        self.answer = Answer::Gave(element);
      },
      | "BufRemoveCursor" => self.remove(pick(step, "who")),
      | "BufEnqueue" => {
        self.fixed_taken += 1;
        self.fixed.enqueue(self.fixed_taken).expect("room");
      },
      | "BufDequeue" => self.dequeue(),
      | "BufModuloRebase" => {
        self.dequeue();
        let indices = (self.fixed.read_idx(), self.fixed.write_idx());
        assert!(indices.1 < INT_MAX, "the indices {indices:?} have gone back");
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let cursor = |who| self.readers.get(&who).copied().unwrap_or_default();
    let behind = |left: usize| self.taken - u32::try_from(left).expect("a small buffer");
    let passed = |who| self.readers.get(&who).map_or(0, |cursor| behind(self.ring.remaining_for(cursor)));
    let fixed_used = u32::try_from(self.fixed.used()).expect("a small buffer");
    Ok(Observation {
      chosen: self.chosen,
      answer: self.answer,
      fixed_taken: self.fixed_taken,
      fixed_given: self.fixed_taken - fixed_used,
      capacity: self.ring.capacity(),
      write_ix: self.ring.write_ix(),
      read_ix: self.ring.read_ix(),
      first: cursor(Who::First),
      second: cursor(Who::Second),
      taken: self.taken,
      freed: behind(self.ring.len()),
      first_passed: passed(Who::First),
      second_passed: passed(Who::Second),
    })
  }
}

impl Driver for Buffers {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Buffers> for Observation {
  fn from_driver(driver: &Buffers) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_ring_buffer_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Buffers::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_ring_buffer_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Buffers::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn fanout_ring_buffer_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, Buffers::default);
}

#[test]
fn fanout_ring_buffer_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, Buffers::default);
}
