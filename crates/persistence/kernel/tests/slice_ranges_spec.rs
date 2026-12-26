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

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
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
  assert_eq!(persistence.slice_for_persistence_id("pid-1"), 111);
  assert_eq!(persistence.slice_for_persistence_id("pid-2"), 112);
  assert_eq!(persistence.slice_for_persistence_id("pid-6712"), 92);
  assert_eq!(Persistence::slice_for_id("pid-1"), 111);
  assert_eq!(Persistence::slice_for_id("pid-2"), 112);
  assert_eq!(Persistence::slice_for_id("pid-6712"), 92);
}

// Persistence slices must: be within the numberOfSlices
#[test]
fn persistence_slices_are_within_number_of_slices() {
  let spec = persistence_spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
  let samples = [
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
  assert_eq!(persistence.slice_ranges(1024).expect("1024 ranges").len(), 1024);
  assert_eq!(persistence.slice_ranges(1024).expect("1024 ranges")[0], 0..=0);
  assert_eq!(persistence.slice_ranges(1024).expect("1024 ranges")[1023], 1023..=1023);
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
