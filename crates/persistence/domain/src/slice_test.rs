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

//! What the judgments about slices decide at their limits.

use super::{PersistenceIdHash, SliceRanges, NUMBER_OF_SLICES};

fn hash_of(id: &str) -> PersistenceIdHash {
  id.encode_utf16().fold(PersistenceIdHash::EMPTY, PersistenceIdHash::with_unit)
}

#[test]
fn the_slices_of_pekko() {
  for (id, slice) in [("", 0), ("pid-1", 111), ("pid-2", 112), ("pid-6712", 92)] {
    assert_eq!(hash_of(id).slice(), slice, "{id}");
  }
}

#[test]
fn the_lowest_hash_has_a_slice() {
  // The documented hash code of this text is `i32::MIN`.
  assert_eq!(hash_of("polygenelubricants").slice(), 0);
}

#[test]
fn only_divisors_split_the_slices() {
  for count in 0..=2 * NUMBER_OF_SLICES {
    let divides = count != 0 && NUMBER_OF_SLICES.is_multiple_of(count);
    assert_eq!(SliceRanges::new(count).is_some(), divides, "{count}");
  }
  assert_eq!(SliceRanges::new(usize::MAX), None);
}

#[test]
fn the_ranges_follow_each_other() {
  let ranges = SliceRanges::new(4).expect("a divisor");
  assert_eq!(
    [0, 1, 2, 3].map(|index| ranges.bounds(index)),
    [Some((0, 255)), Some((256, 511)), Some((512, 767)), Some((768, 1023))]
  );
  assert_eq!(ranges.bounds(4), None);
  assert_eq!(ranges.bounds(usize::MAX), None);
}
