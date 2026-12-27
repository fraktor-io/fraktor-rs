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

use alloc::vec::Vec;
use core::cmp::Ordering;

/// A map whose merge keeps the higher value of every key. The entries are sorted by key, and no key is
/// there twice.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct JoinMap<K, V> {
  entries: Vec<(K, V)>,
}

impl<K, V> JoinMap<K, V> {
  pub(crate) const fn new() -> Self {
    Self { entries: Vec::new() }
  }

  pub(crate) const fn len(&self) -> usize {
    self.entries.len()
  }

  pub(crate) fn iter(&self) -> impl Iterator<Item = &(K, V)> {
    self.entries.iter()
  }
}

impl<K: Ord + Clone, V: Ord + Copy> JoinMap<K, V> {
  /// The place of a key, and whether the key is there. Every key before `from` is lower.
  fn find(&self, key: &K, from: usize) -> (usize, bool) {
    let (mut low, mut high) = (from, self.entries.len());
    while low < high {
      let middle = low + (high - low) / 2;
      match self.entries[middle].0.cmp(key) {
        | Ordering::Less => low = middle + 1,
        | Ordering::Equal => return (middle, true),
        | Ordering::Greater => high = middle,
      }
    }
    (low, false)
  }

  pub(crate) fn get(&self, key: &K) -> Option<V> {
    let (index, found) = self.find(key, 0);
    if found {
      Some(self.entries[index].1)
    } else {
      None
    }
  }

  /// Sets the value of a key and returns the one it had.
  pub(crate) fn put(&mut self, key: K, value: V) -> Option<V> {
    let (index, found) = self.find(&key, 0);
    if found {
      let previous = self.entries[index].1;
      self.entries[index].1 = value;
      Some(previous)
    } else {
      self.insert(index, key, value);
      None
    }
  }

  /// Adds a key at the place that `find` gave. The end is a case of its own, because the Lean model of
  /// `Vec::insert` does not know it.
  fn insert(&mut self, index: usize, key: K, value: V) {
    if index < self.entries.len() {
      self.entries.insert(index, (key, value));
    } else {
      self.entries.push((key, value));
    }
  }

  /// Whether the key was there.
  pub(crate) fn remove(&mut self, key: &K) -> bool {
    let (index, found) = self.find(key, 0);
    if found {
      self.entries.remove(index);
    }
    found
  }

  /// Whether `that` does not know the key at a place, and the value there is not above `floor`.
  pub(crate) fn is_unknown(&self, index: usize, that: &Self, floor: V) -> bool {
    let (key, value) = (&self.entries[index].0, self.entries[index].1);
    if matches!(value.cmp(&floor), Ordering::Greater) {
      false
    } else {
      that.get(key).is_none()
    }
  }

  /// Removes every entry that [`is_unknown`](Self::is_unknown), and answers whether there was one.
  pub(crate) fn forget_unknown(&mut self, that: &Self, floor: V) -> bool {
    let (mut index, mut forgot) = (0, false);
    while index < self.entries.len() {
      if self.is_unknown(index, that, floor) {
        self.entries.remove(index);
        forgot = true;
      } else {
        index += 1;
      }
    }
    forgot
  }

  /// Raises the value at a place to `value` if it is lower, and answers whether it was.
  fn raise(&mut self, index: usize, value: V) -> bool {
    let current = self.entries[index].1;
    let lower = matches!(current.cmp(&value), Ordering::Less);
    if lower {
      self.entries[index].1 = value;
    }
    lower
  }

  /// Whether the merge changed anything.
  pub(crate) fn merge(&mut self, that: &Self) -> bool {
    let (mut from, mut other, mut changed) = (0, 0, false);
    while other < that.entries.len() {
      let (key, value) = (&that.entries[other].0, that.entries[other].1);
      let (index, found) = self.find(key, from);
      let differs = if found {
        self.raise(index, value)
      } else {
        self.insert(index, key.clone(), value);
        true
      };
      changed = changed || differs;
      from = index + 1;
      other += 1;
    }
    changed
  }

  /// Whether a value is below the one of `that`, and whether one is above it. A missing key is below every
  /// value. One walk over both maps answers it, and stops as soon as both are true.
  pub(crate) fn differences(&self, that: &Self) -> (bool, bool) {
    let (mut below, mut above, mut mine, mut theirs) = (false, false, 0, 0);
    while mine < self.entries.len() && theirs < that.entries.len() && !(below && above) {
      let ((key, value), (other_key, other_value)) = (&self.entries[mine], &that.entries[theirs]);
      match key.cmp(other_key) {
        | Ordering::Less => {
          above = true;
          mine += 1;
        },
        | Ordering::Greater => {
          below = true;
          theirs += 1;
        },
        | Ordering::Equal => {
          match value.cmp(other_value) {
            | Ordering::Less => below = true,
            | Ordering::Equal => {},
            | Ordering::Greater => above = true,
          }
          mine += 1;
          theirs += 1;
        },
      }
    }
    if theirs < that.entries.len() {
      below = true;
    }
    if mine < self.entries.len() {
      above = true;
    }
    (below, above)
  }
}
