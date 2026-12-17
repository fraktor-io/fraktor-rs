// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala`
//! (13 cases, Pekko v2.0.0), `CountMinSketch` tests, and 1:1 MBT replay of
//! `remote_heavy_hitters.qnt` (#451).

mod support {
  mod remote_mbt;
  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::slice::from_ref;

use fraktor_remote_kernel::kernel::compress::{
  CountMinSketch, CountMinSketchError, HeavyHitters, HeavyHittersError, SketchHashable,
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MockHashCode(&'static str, i32);

impl SketchHashable for MockHashCode {
  fn sketch_hash(&self) -> i32 {
    self.1
  }
}

fn check_set<T: Ord + Clone + Eq + SketchHashable + Debug>(h: &HeavyHitters<T>, exp: &[T]) {
  assert_eq!(h.iter().cloned().collect::<BTreeSet<_>>(), exp.iter().cloned().collect());
}

fn step_set(h: &mut HeavyHitters<&'static str>, item: &'static str, w: i64, ok: bool, exp: &[&'static str]) {
  assert_eq!(h.update(item, w), ok);
  check_set(h, exp);
}

fn step_low(h: &mut HeavyHitters<&'static str>, item: &'static str, w: i64, ok: bool, lowest: i64) {
  assert_eq!(h.update(item, w), ok);
  assert_eq!(h.lowest_hitter_weight(), lowest);
}

#[test]
fn should_work() {
  let mut h = HeavyHitters::new(4).expect("max=4");
  step_set(&mut h, "A", 10, true, &["A"]);
  step_set(&mut h, "B", 20, true, &["A", "B"]);
  step_set(&mut h, "C", 1, true, &["A", "B", "C"]);
  step_set(&mut h, "D", 100, true, &["A", "B", "C", "D"]);
  step_set(&mut h, "E", 200, true, &["A", "B", "D", "E"]);
  step_set(&mut h, "BB", 22, true, &["B", "BB", "D", "E"]);
  step_set(&mut h, "a", 1, false, &["B", "BB", "D", "E"]);
}

#[test]
fn correctly_replace_a_hitter() {
  let mut h = HeavyHitters::new(4).expect("max=4");
  step_set(&mut h, "A", 10, true, &["A"]);
  assert!(!h.update("A", 12) && !h.update("A", 22));
  check_set(&h, &["A"]);
}

#[test]
fn correctly_drop_least_heavy_hitter_when_more_than_n_inserted() {
  let mut h = HeavyHitters::new(4).expect("max=4");
  assert!(h.update("A", 1) && h.update("B", 22) && h.update("C", 33));
  check_set(&h, &["A", "B", "C"]);
  assert_eq!(h.lowest_hitter_weight(), 0);
  step_set(&mut h, "D", 100, true, &["A", "B", "C", "D"]);
  step_set(&mut h, "X", 999, true, &["X", "B", "C", "D"]);
}

fn check_collision(hash: i32) {
  let mut h = HeavyHitters::new(2).expect("max=2");
  let (a, b) = (MockHashCode("A", hash), MockHashCode("B", hash));
  assert!(h.update(a.clone(), 1) && h.lowest_hitter_weight() == 0);
  check_set(&h, from_ref(&a));
  assert!(h.update(b.clone(), 2) && h.lowest_hitter_weight() == 1);
  assert!(!h.update(a.clone(), 10) && h.lowest_hitter_weight() == 2);
  assert!(!h.update(b.clone(), 100) && h.lowest_hitter_weight() == 10);
  check_set(&h, &[a, b]);
}

#[test]
fn replace_right_item_when_hash_codes_collide() {
  check_collision(1);
}

#[test]
fn replace_right_item_when_hash_codes_collide_and_equal_zero() {
  check_collision(0);
}

#[test]
fn behave_when_something_drops_from_hitter_and_comes_back() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  assert!(h.update("A", 1) && h.update("B", 2) && h.update("C", 3) && h.update("A", 10));
}

#[test]
fn allow_updating_lower_weight_entries_when_capacity_available() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  assert!(h.update("A", 100) && h.update("B", 1));
}

#[test]
fn discard_zero_weight_entries() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  assert!(!h.update("A", 0) && h.update("B", 1) && !h.update("A", 0));
  assert!(!h.update("B", -5) && h.lowest_hitter_weight() == 0 && h.update("C", 1));
  check_set(&h, &["B", "C"]);
}

#[test]
fn maintain_lowest_hitter_weight() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  step_low(&mut h, "A", 1, true, 0);
  step_low(&mut h, "B", 2, true, 1);
  step_low(&mut h, "A", 2, false, 2);
  step_low(&mut h, "A", 3, false, 2);
  step_low(&mut h, "B", 4, false, 3);
}

#[test]
fn kick_out_smallest_hitter_if_full() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  step_low(&mut h, "A", 1, true, 0);
  step_low(&mut h, "B", 2, true, 1);
  step_low(&mut h, "C", 3, true, 2);
  step_low(&mut h, "B", 4, false, 3);
}

#[test]
fn support_weight_decrease_from_frequency_sketch_reset() {
  let mut h = HeavyHitters::new(2).expect("max=2");
  assert!(h.update("A", 10) && h.update("B", 20) && h.lowest_hitter_weight() == 10);
  step_low(&mut h, "A", 5, false, 5);
  step_set(&mut h, "C", 8, true, &["B", "C"]);
}

#[test]
fn restore_heap_property_upward_when_weight_decreases() {
  let mut h = HeavyHitters::new(4).expect("max=4");
  assert!(h.update("A", 10) && h.update("B", 20) && h.update("C", 30) && h.update("D", 40));
  step_low(&mut h, "D", 1, false, 1);
  check_set(&h, &["A", "B", "C", "D"]);
  step_set(&mut h, "E", 15, true, &["A", "B", "C", "E"]);
}

#[test]
fn be_disabled_with_max_zero() {
  let mut h = HeavyHitters::new(0).expect("max=0");
  assert_eq!(h.max(), 0);
  step_set(&mut h, "A", 10, true, &[]);
  step_set(&mut h, "B", 5, false, &[]);
  step_set(&mut h, "C", 15, true, &[]);
  assert_eq!(HeavyHitters::<&str>::new(3).unwrap_err(), HeavyHittersError::InvalidMax { max: 3 });
}

#[test]
fn count_min_sketch_validates_and_estimates_monotonically() {
  assert_eq!(CountMinSketch::new(4, 3, 0).unwrap_err(), CountMinSketchError::InvalidDimensions { depth: 4, width: 3 });
  let mut s = CountMinSketch::new(4, 1024, 42).expect("valid");
  assert_eq!((s.depth(), s.width(), s.size()), (4, 1024, 0));
  assert!((s.relative_error() - 2.0 / 1024.0).abs() < 1e-12 && (s.confidence() - 0.9375).abs() < 1e-12);
  assert_eq!(s.add_and_estimate("A", -1), Err(CountMinSketchError::NegativeIncrement { count: -1 }));
  assert_eq!(s.add_and_estimate("A", 5), Ok(5));
  assert_eq!((s.add_and_estimate("A", 7), s.estimate_count("A")), (Ok(12), 12));
  assert_eq!((s.add_and_estimate(&42_i32, 3), s.add_and_estimate(&99_i64, 4)), (Ok(3), Ok(4)));
  assert_eq!((s.add_and_estimate(&1.5_f64, 2), s.add_and_estimate(&2.5_f32, 1)), (Ok(2), Ok(1)));
  assert_eq!(s.add_and_estimate(&b"abc"[..], 6), Ok(6));
  let mut total = s.size();
  for k in 1_i32..=16_i32 {
    let est = s.add_and_estimate(&k, i64::from(k)).expect("add");
    total += i64::from(k);
    assert!(est >= i64::from(k) && est <= total);
  }
}

fn state_json(lowest: i64, admitted: bool, sketch_size: i64, last_est: i64) -> Value {
  json!({
    "lowestWeight": { "#bigint": lowest.to_string() }, "lastAdmitted": admitted,
    "sketchSize": { "#bigint": sketch_size.to_string() }, "lastEstimate": { "#bigint": last_est.to_string() },
  })
}

struct Harness {
  hitters: HeavyHitters<i32>,
  sketch: CountMinSketch,
  admitted: bool,
  estimate: i64,
}

impl Harness {
  fn new() -> Self {
    Self {
      hitters: HeavyHitters::new(2).expect("default"),
      sketch: CountMinSketch::new(4, 1024, 0).expect("sketch"),
      admitted: false,
      estimate: 0,
    }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "initWith" => {
        self.hitters = HeavyHitters::new(args[0].parse().expect("max")).expect("max");
        self.sketch = CountMinSketch::new(4, 1024, 0).expect("sketch");
        self.admitted = false;
        self.estimate = 0;
      },
      | "update" => self.admitted = self.hitters.update(args[0].parse().expect("e"), args[1].parse().expect("c")),
      | "sketchAdd" => {
        let elem: i32 = args[0].parse().expect("e");
        self.estimate = self.sketch.add_and_estimate(&elem, args[1].parse().expect("c")).expect("add");
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    state_json(self.hitters.lowest_hitter_weight(), self.admitted, self.sketch.size(), self.estimate)
  }
}

#[test]
fn remote_heavy_hitters_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_heavy_hitters_traces.json")) {
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_heavy_hitters_rejects_mutants() {
  for (name, raw, run, step, act, actual, mutant) in [
    (
      "admit_zero_weight",
      include_str!("remote_heavy_hitters_admit_zero_weight_traces.json"),
      "discardZeroWeightTest",
      1,
      "update(1, 0)",
      state_json(0, false, 0, 0),
      state_json(0, true, 0, 0),
    ),
    (
      "stale_lowest_weight",
      include_str!("remote_heavy_hitters_stale_lowest_weight_traces.json"),
      "weightDecreaseBubblesUpTest",
      3,
      "update(2, 5)",
      state_json(5, false, 0, 0),
      state_json(10, false, 0, 0),
    ),
  ] {
    let mut harness = Harness::new();
    let diff = mismatch(&load::<Value>(raw)[run], |a| harness.apply(a)).expect("mutant diverges");
    assert_eq!((diff.step, diff.action.as_str(), diff.actual, diff.expected), (step, act, actual, mutant), "{name}");
  }
}
