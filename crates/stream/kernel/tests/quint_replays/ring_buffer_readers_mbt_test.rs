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

//! Replays `specs/impl/ring_buffer_readers_impl.qnt` over a [`ResizableMultiReaderRingBuffer`].

use std::{
  cell::Cell,
  collections::{BTreeMap, BTreeSet},
};

use fraktor_stream_kernel::kernel::buffer::{ResizableMultiReaderRingBuffer, RingCursor};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/impl/ring_buffer_readers_impl.qnt";
const CACHE: &str = "ring_buffer_readers_impl";
const READERS: [u8; 3] = [0, 1, 2];

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[("onlyTheLastReaderScansTest", 13), ("joiningLeavingAndGrowthKeepTheCountTest", 23)];

const MUTANTS: &[(&str, &str)] = &[
  ("mutantReadAlwaysScansTest", "step 6 Read.looks: expected 4, got 1"),
  // The count is one too high, so the last reader at the oldest element does not scan.
  ("mutantLeaveIsNotCountedTest", "step 8 Read.looks: expected 1, got 3"),
  ("mutantReadFreesForAllTest", "step 4 Read.readIx: expected 1, got 0"),
];

/// What the spec says about the buffer, its readers, and the cost of the last step.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  capacity: usize,
  write_ix: u64,
  read_ix: u64,
  /// The cursor of each reader, or 0 for one that is not there.
  cursors: BTreeMap<u8, u64>,
  looks: usize,
  seen: Seen,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  present: BTreeSet<u8>,
}

/// A cursor that counts how often the buffer looks at it.
#[derive(Default)]
struct CountingCursor {
  index: u64,
  looks: Cell<usize>,
}

impl RingCursor for CountingCursor {
  fn cursor(&self) -> u64 {
    self.looks.set(self.looks.get() + 1);
    self.index
  }

  fn set_cursor(&mut self, index: u64) {
    self.index = index;
  }
}

struct SharedBuffer {
  ring: ResizableMultiReaderRingBuffer<u32>,
  readers: BTreeMap<u8, CountingCursor>,
  /// The number of elements written, which is also the last element.
  written: u32,
  /// The looks at the cursor of a reader that left in the last step.
  looks_at_removed: usize,
}

impl Default for SharedBuffer {
  fn default() -> Self {
    let ring = ResizableMultiReaderRingBuffer::new(2, 4).expect("valid sizes");
    Self { ring, readers: BTreeMap::new(), written: 0, looks_at_removed: 0 }
  }
}

impl SharedBuffer {
  fn join(&mut self, reader: u8) {
    let mut cursor = CountingCursor::default();
    self.ring.init_cursor(&mut cursor);
    self.readers.insert(reader, cursor);
  }

  fn write(&mut self) {
    self.written += 1;
    assert!(self.ring.write(self.written, &mut self.readers), "the buffer has room");
  }

  /// Each reader gets the elements in order: the one it reads is as old as the number it has left to read.
  fn read(&mut self, reader: u8) {
    let unread = self.ring.write_ix() - self.readers[&reader].index;
    let expected = u64::from(self.written) - unread + 1;
    let element = self.ring.read(reader, &mut self.readers).expect("an unread element");
    assert_eq!(u64::from(element), expected, "the element of reader {reader}");
  }

  fn leave(&mut self, reader: u8) {
    let removed = self.readers.remove(&reader).expect("a present reader");
    self.ring.on_cursor_removed(&removed, &mut self.readers);
    self.looks_at_removed = removed.looks.get();
  }
}

impl ReplayDriver for SharedBuffer {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.readers.values().for_each(|cursor| cursor.looks.set(0));
    self.looks_at_removed = 0;
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Join" => self.join(pick(step, "reader")),
      | "Write" => self.write(),
      | "Read" => self.read(pick(step, "reader")),
      | "Leave" => self.leave(pick(step, "reader")),
      | "Idle" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let looks: usize = self.readers.values().map(|cursor| cursor.looks.get()).sum();
    Ok(Observation {
      capacity: self.ring.capacity(),
      write_ix: self.ring.write_ix(),
      read_ix: self.ring.read_ix(),
      cursors: READERS.map(|reader| (reader, self.readers.get(&reader).map_or(0, |cursor| cursor.index))).into(),
      looks: looks + self.looks_at_removed,
      seen: Seen { present: self.readers.keys().copied().collect() },
    })
  }
}

impl Driver for SharedBuffer {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SharedBuffer> for Observation {
  fn from_driver(driver: &SharedBuffer) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn ring_buffer_readers_replays_all_runs() {
  replay_mbt(SPEC, RUNS, SharedBuffer::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn ring_buffer_readers_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, SharedBuffer::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn ring_buffer_readers_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, SharedBuffer::default);
}

#[test]
fn ring_buffer_readers_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, SharedBuffer::default);
}
