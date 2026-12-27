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

use alloc::vec::Vec;
use core::cmp::Ordering;

/// What a version means: four numbers and the text after them, in UTF-16 code units
/// (`Version.scala:50-51`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(super) struct VersionParts {
  pub(super) first: i32,
  pub(super) second: i32,
  pub(super) third: i32,
  pub(super) fourth: i32,
  pub(super) rest: Vec<u16>,
}

impl VersionParts {
  /// `Version.scala:156-183`.
  pub(super) fn compare(&self, other: &Self) -> Ordering {
    match self.compare_numbers(other) {
      | Ordering::Equal => compare_rest(&self.rest, &other.rest),
      | decided => decided,
    }
  }

  const fn compare_numbers(&self, other: &Self) -> Ordering {
    let first = compare_number(self.first, other.first);
    if !matches!(first, Ordering::Equal) {
      return first;
    }
    let second = compare_number(self.second, other.second);
    if !matches!(second, Ordering::Equal) {
      return second;
    }
    let third = compare_number(self.third, other.third);
    if !matches!(third, Ordering::Equal) {
      return third;
    }
    compare_number(self.fourth, other.fourth)
  }
}

/// The sign of the difference, which wraps as upstream's does (`Version.scala:163`).
const fn compare_number(this: i32, other: i32) -> Ordering {
  let difference = this.wrapping_sub(other);
  if difference < 0 {
    Ordering::Less
  } else if difference == 0 {
    Ordering::Equal
  } else {
    Ordering::Greater
  }
}

/// No text is newer than any text (`Version.scala:171-176`).
fn compare_rest(this: &[u16], other: &[u16]) -> Ordering {
  if this.is_empty() && !other.is_empty() {
    return Ordering::Greater;
  }
  if other.is_empty() && !this.is_empty() {
    return Ordering::Less;
  }
  compare_units(this, other)
}

const fn compare_units(this: &[u16], other: &[u16]) -> Ordering {
  let mut index = 0;
  while index < this.len() && index < other.len() {
    if this[index] < other[index] {
      return Ordering::Less;
    }
    if this[index] > other[index] {
      return Ordering::Greater;
    }
    index += 1;
  }
  if this.len() < other.len() {
    Ordering::Less
  } else if this.len() == other.len() {
    Ordering::Equal
  } else {
    Ordering::Greater
  }
}
