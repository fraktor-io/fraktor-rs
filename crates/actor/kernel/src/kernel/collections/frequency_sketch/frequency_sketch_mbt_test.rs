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

//! Model-based tests that replay `crates/actor/kernel/specs/impl/frequency_sketch_test_impl.qnt`
//! (`main = "narrow"` and `main = "wide"`) traces against
//! [`CounterMatrix`](super::super::counter_matrix::CounterMatrix) via `quint-connect`.

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::super::{
  counter_bits::CounterBits, counter_matrix::CounterMatrix, reset_size::ResetSize, sketch_depth::SketchDepth,
  sketch_width::SketchWidth, FrequencySketch, FrequencySketchHasher, FrequencySketchSettings, StringHasher,
};
use crate::kernel::tests::{
  assert_all_rejected, pick_i64, pick_value, rejected_as_named, replay_mbt, run_mbt, ModelEntry,
};

use std::io;
type CounterMap = BTreeMap<(i64, i64), i64>;
type RowSizeMap = BTreeMap<i64, i64>;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct NarrowState {
  #[serde(
    rename = "narrow::frequency_sketch_model::counters",
    alias = "bugNoOddAdjust::frequency_sketch_model::counters",
    alias = "bugNoSaturation::frequency_sketch_model::counters",
    alias = "bugStaleSize::frequency_sketch_model::counters",
    alias = "bugFirstRowSize::frequency_sketch_model::counters"
  )]
  counters: CounterMap,
  #[serde(
    rename = "narrow::frequency_sketch_model::rowSizes",
    alias = "bugNoOddAdjust::frequency_sketch_model::rowSizes",
    alias = "bugNoSaturation::frequency_sketch_model::rowSizes",
    alias = "bugStaleSize::frequency_sketch_model::rowSizes",
    alias = "bugFirstRowSize::frequency_sketch_model::rowSizes"
  )]
  row_sizes: RowSizeMap,
  #[serde(
    rename = "narrow::frequency_sketch_model::updatedSize",
    alias = "bugNoOddAdjust::frequency_sketch_model::updatedSize",
    alias = "bugNoSaturation::frequency_sketch_model::updatedSize",
    alias = "bugStaleSize::frequency_sketch_model::updatedSize",
    alias = "bugFirstRowSize::frequency_sketch_model::updatedSize"
  )]
  updated_size: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct WideState {
  #[serde(rename = "wide::frequency_sketch_model::counters")]
  counters: CounterMap,
  #[serde(rename = "wide::frequency_sketch_model::rowSizes")]
  row_sizes: RowSizeMap,
  #[serde(rename = "wide::frequency_sketch_model::updatedSize")]
  updated_size: i64,
}

#[derive(Clone, Copy)]
struct MatrixShape {
  depth: i32,
  width: i32,
  counter_bits: i32,
  reset_size: i32,
  cells: usize,
}

impl MatrixShape {
  const NARROW: Self = Self { depth: 2, width: 4, counter_bits: 2, reset_size: 10, cells: 32 };
  const WIDE: Self = Self { depth: 3, width: 32, counter_bits: 8, reset_size: 12, cells: 32 };

  fn build_matrix(self) -> CounterMatrix {
    CounterMatrix::new(
      SketchDepth::parse(self.depth).expect("valid settings"),
      SketchWidth::of(self.width, 1).expect("valid settings"),
      CounterBits::parse(self.counter_bits).expect("valid settings"),
      ResetSize::of(self.reset_size, 1.0),
    )
  }
}

struct CounterMatrixCore {
  shape: MatrixShape,
  matrix: CounterMatrix,
  place: BTreeMap<(i64, i64), i64>,
}

impl CounterMatrixCore {
  fn new(shape: MatrixShape) -> Self {
    Self { shape, matrix: shape.build_matrix(), place: BTreeMap::new() }
  }

  fn apply_step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        let place: BTreeMap<(i64, i64), i64> = pick_value(step, "p")?;
        self.matrix = self.shape.build_matrix();
        self.place = place;
        Ok(())
      },
      | "step" | "stepNoReset" | "stepAndReset" => {
        let v = pick_i64(step, "v")?;
        let mut updated = false;
        for r in 0..self.matrix.depth() {
          let pos = *self
            .place
            .get(&(v, r as i64))
            .ok_or_else(|| io::Error::other(format!("missing placement for ({v}, {r})")))?;
          if self.matrix.increment(r, pos as i32) {
            updated = true;
          }
        }
        if updated {
          self.matrix.record_update();
        }
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected frequency_sketch action `{other}`")).into()),
    }
  }

  fn snapshot(&self) -> (CounterMap, RowSizeMap, i64) {
    let mut counters = BTreeMap::new();
    let mut row_sizes = BTreeMap::new();
    for r in 0..self.matrix.depth() {
      let mut sum = 0_i64;
      for pos in 0..self.shape.cells {
        let c = i64::from(self.matrix.counter(r, pos as i32));
        sum += c;
        counters.insert((r as i64, pos as i64), c);
      }
      row_sizes.insert(r as i64, sum);
    }
    (counters, row_sizes, i64::from(self.matrix.size()))
  }
}

/// Exercises `FrequencySketch::frequency` directly on a sketch with unequal row
/// counters (e.g. `[2, 1]`) and verifies it returns the smallest counter across rows.
fn assert_frequency_sketch_returns_smallest_counter() {
  let mut sketch: FrequencySketch<str> = FrequencySketch::new(
    4,
    FrequencySketchSettings { depth: 2, width_multiplier: 1, counter_bits: 2, reset_multiplier: 10.0 },
  )
  .expect("valid settings");
  let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
  let mut observed_unequal_rows = false;
  for k in keys {
    sketch.increment(k);
    for probe in keys {
      let hash = StringHasher::default().hash(probe);
      let rehash = FrequencySketch::<str>::rehash(hash);
      let row_counters: Vec<i32> = (0..sketch.counters.depth())
        .map(|row| sketch.counters.counter(row, FrequencySketch::<str>::row_hash(hash, rehash, row)))
        .collect();
      if row_counters.iter().min() != row_counters.iter().max() {
        observed_unequal_rows = true;
      }
      let est = sketch.frequency(probe);
      assert!(
        row_counters.iter().all(|&c| est <= c) && row_counters.contains(&est),
        "FrequencySketch::frequency({probe})={est} must equal the minimum of row counters {row_counters:?}"
      );
    }
  }
  assert!(observed_unequal_rows, "expected at least one key with unequal row counters across narrow rows");
}

struct NarrowDriver(CounterMatrixCore);

impl Default for NarrowDriver {
  fn default() -> Self {
    Self(CounterMatrixCore::new(MatrixShape::NARROW))
  }
}

impl State<NarrowDriver> for NarrowState {
  fn from_driver(driver: &NarrowDriver) -> Result<Self> {
    let (counters, row_sizes, updated_size) = driver.0.snapshot();
    Ok(Self { counters, row_sizes, updated_size })
  }
}

impl ReplayDriver for NarrowDriver {
  type State = NarrowState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.apply_step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for NarrowDriver {
  type State = NarrowState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

struct WideDriver(CounterMatrixCore);

impl Default for WideDriver {
  fn default() -> Self {
    Self(CounterMatrixCore::new(MatrixShape::WIDE))
  }
}

impl State<WideDriver> for WideState {
  fn from_driver(driver: &WideDriver) -> Result<Self> {
    let (counters, row_sizes, updated_size) = driver.0.snapshot();
    Ok(Self { counters, row_sizes, updated_size })
  }
}

impl ReplayDriver for WideDriver {
  type State = WideState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.apply_step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WideDriver {
  type State = WideState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_sketch_narrow_mbt() {
  assert_frequency_sketch_returns_smallest_counter();
  run_mbt(
    "frequency_sketch_narrow_mbt",
    "../../crates/actor/kernel/specs/impl/frequency_sketch_test_impl.qnt",
    Some("narrow"),
    "0x2a01",
    40,
    25,
    NarrowDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_sketch_wide_mbt() {
  run_mbt(
    "frequency_sketch_wide_mbt",
    "../../crates/actor/kernel/specs/impl/frequency_sketch_test_impl.qnt",
    Some("wide"),
    "0x2a02",
    40,
    25,
    WideDriver::default(),
  );
}

/// What a broken model must differ from the counter matrix in.
type NarrowDiffers = fn(&NarrowState, &NarrowState) -> bool;

/// The parameters of the `narrow` module of `frequency_sketch_test.qnt`, with
/// the model's `Bug` switch.
fn narrow_params(bug: &str) -> String {
  format!("Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = \"{bug}\"")
}

// The model `crates/actor/kernel/specs/impl/frequency_sketch_impl.qnt` on its own (#739, item
// 31), with the `narrow` parameters, from a seed of its own.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_sketch_model_matches_rust() {
  let entry = ModelEntry::new("frequency_sketch", "narrow", &narrow_params("none"), None);
  replay_mbt(
    "frequency_sketch_model_matches_rust",
    entry.spec(),
    Some("narrow"),
    "0x31",
    40,
    25,
    NarrowDriver::default(),
  )
  .expect("the counter matrix follows the model");
}

/// The broken counter models: the model's `Bug` switch, the module of
/// `frequency_sketch_test.qnt` that sets it on the `narrow` parameters, and
/// what each must differ from the counter matrix in (#979).
const BROKEN_COUNTER_MODELS: [(&str, &str, NarrowDiffers); 4] = [
  ("noOddAdjust", "bugNoOddAdjust", |model, rust| model.row_sizes != rust.row_sizes),
  ("noSaturation", "bugNoSaturation", |model, rust| model.counters != rust.counters),
  ("staleSize", "bugStaleSize", |model, rust| model.updated_size != rust.updated_size),
  ("firstRowSize", "bugFirstRowSize", |model, rust| model.updated_size != rust.updated_size),
];

// Negative controls of `frequency_sketch_narrow_mbt`: the `bug*` modules of the
// registered `frequency_sketch_test.qnt`, whose counters or sizes leave the
// fixed model within these traces. `maxFrequency` changes only the
// frequency the model reads, which the compared state does not hold.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_broken_counter_models() {
  assert_all_rejected(BROKEN_COUNTER_MODELS.iter().map(|&(bug, module, differs)| {
    rejected_as_named(bug, NarrowDriver::default(), None, differs, |observed| {
      replay_mbt(
        "frequency_sketch_broken_model",
        "../../crates/actor/kernel/specs/impl/frequency_sketch_test_impl.qnt",
        Some(module),
        "0x2a01",
        40,
        25,
        observed,
      )
    })
  }));
}

// The same broken counters, made from the model `frequency_sketch.qnt` on its
// own, as the negative controls of `frequency_sketch_model_matches_rust`.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_frequency_sketch_model_mutants() {
  assert_all_rejected(BROKEN_COUNTER_MODELS.iter().map(|&(bug, _, differs)| {
    let entry = ModelEntry::new("frequency_sketch", "narrow", &narrow_params(bug), None);
    rejected_as_named(bug, NarrowDriver::default(), None, differs, |observed| {
      replay_mbt(
        &format!("frequency_sketch_model_broken_model_{bug}"),
        entry.spec(),
        Some("narrow"),
        "0x2a01",
        40,
        25,
        observed,
      )
    })
  }));
}
