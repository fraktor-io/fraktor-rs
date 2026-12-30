// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Apache Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/SliceRangesSpec.scala`.
//!
//! All five cases are ported here. The test without a case name pins the refused numbers of ranges
//! (`Persistence.scala:479-482`).

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_port::execution_host;
use fraktor_persistence_kernel::extension::{Persistence, PersistenceSetup, SliceRangeError};
use fraktor_testkit::fraktorspec::FraktorSpec;

fn persistence_spec() -> FraktorSpec {
  let setup = PersistenceSetup::new();
  FraktorSpec::with_setup("SliceRangesSpec", ActorSystemSetup::empty().with_setup(setup))
}

// Persistence slices must: have fixed numberOfSlices
#[test]
fn persistence_slices_have_fixed_number_of_slices() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  assert_eq!(persistence.number_of_slices(), 1024);
  assert_eq!(Persistence::NUMBER_OF_SLICES, 1024);
}

// Persistence slices must: be deterministic from persistence id
#[test]
fn persistence_slices_are_deterministic_from_persistence_id() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  for (pid, slice) in [("pid-1", 111), ("pid-2", 112), ("pid-6712", 92)] {
    assert_eq!(persistence.slice_for_persistence_id(pid), slice, "pid={pid}");
    assert_eq!(Persistence::slice_for_id(pid), slice, "pid={pid}");
  }
}

// Persistence slices must: be within the numberOfSlices
#[test]
fn persistence_slices_are_within_number_of_slices() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  let random = format!("pid-{:016x}{:016x}", execution_host().random_u64(), execution_host().random_u64());
  let samples = [
    random.as_str(),
    "",
    "pid-0",
    "pid-999999999999999",
    "entity|a-b-c-d-e-f-1234567890",
    "polygenelubricants",
    "日本語-persistence-id-🚀",
  ];
  for pid in samples {
    let slice = persistence.slice_for_persistence_id(pid);
    assert!(slice < persistence.number_of_slices(), "pid={pid} slice={slice}");
  }
}

// Persistence slices must: create ranges
#[test]
fn persistence_slices_create_ranges() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  assert_eq!(persistence.slice_ranges(4).expect("4 ranges"), vec![0..=255, 256..=511, 512..=767, 768..=1023]);
  assert_eq!(persistence.slice_ranges(1).expect("1 range"), vec![0..=1023]);
  // Every accepted number of ranges covers all slices once, in order, with ranges of the same size.
  for number_of_ranges in [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024] {
    let ranges = persistence.slice_ranges(number_of_ranges).expect("valid number of ranges");
    assert_eq!(ranges.len(), number_of_ranges);
    let size = persistence.number_of_slices() / number_of_ranges;
    assert!(ranges.iter().all(|range| range.clone().count() == size), "{number_of_ranges} ranges");
    let slices: Vec<usize> = ranges.into_iter().flatten().collect();
    assert_eq!(slices, (0..persistence.number_of_slices()).collect::<Vec<_>>(), "{number_of_ranges} ranges");
  }
}

// Persistence slices must: create ranges for Java
#[test]
fn persistence_slices_create_ranges_as_pairs_of_bounds() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  // `getSliceRanges` gives a `Pair` of the two bounds, both of which belong to the range.
  let ranges = persistence.slice_ranges(4).expect("4 ranges");
  let pairs: Vec<(usize, usize)> = ranges.iter().map(|range| (*range.start(), *range.end())).collect();
  assert_eq!(pairs, [(0, 255), (256, 511), (512, 767), (768, 1023)]);
}

#[test]
fn persistence_slices_reject_invalid_number_of_ranges() {
  for bad in [0, 3, 5, 6, 1023, 1025] {
    assert_eq!(
      Persistence::split_slice_ranges(bad),
      Err(SliceRangeError::InvalidNumberOfRanges { number_of_ranges: bad, number_of_slices: 1024 })
    );
  }
}
