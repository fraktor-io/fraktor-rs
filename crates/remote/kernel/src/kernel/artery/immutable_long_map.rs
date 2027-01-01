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

//! Sorted-array immutable map keyed by `i64` (`ImmutableLongMap.scala`).

use alloc::vec::Vec;
use core::{
  fmt,
  hash::{Hash, Hasher},
  iter::Copied,
  slice::Iter,
};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Specialized immutable map for `i64` keys backed by sorted parallel arrays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableLongMap<V> {
  keys: Vec<i64>,
  values: DropOneByOne<Vec<V>>,
}

impl<V> ImmutableLongMap<V> {
  /// Creates an empty map.
  #[must_use]
  pub const fn empty() -> Self {
    Self { keys: Vec::new(), values: DropOneByOne(Vec::new()) }
  }

  /// Returns the number of entries in this map.
  #[must_use]
  pub const fn size(&self) -> usize {
    self.keys.len()
  }

  /// Returns `true` when the map has no entries.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.keys.is_empty()
  }

  /// Looks up `key` in `O(log n)` without allocation.
  #[must_use]
  pub fn get(&self, key: i64) -> Option<&V> {
    self.keys.binary_search(&key).ok().map(|index| &self.values[index])
  }

  /// Returns `true` if `key` is present in this map.
  #[must_use]
  pub fn contains(&self, key: i64) -> bool {
    self.keys.binary_search(&key).is_ok()
  }

  /// Returns an iterator over all keys in ascending order.
  pub fn keys_iter(&self) -> Copied<Iter<'_, i64>> {
    self.keys.iter().copied()
  }

  /// Returns a new map with `key` mapped to `value`, leaving `self` unchanged.
  #[must_use]
  pub fn updated(&self, key: i64, value: V) -> Self
  where
    V: Clone,
  {
    let mut keys = self.keys.clone();
    let mut values = self.values.clone();
    match keys.binary_search(&key) {
      | Ok(index) => values[index] = value,
      | Err(insert_at) => {
        keys.insert(insert_at, key);
        values.insert(insert_at, value);
      },
    }
    Self { keys, values }
  }

  /// Returns a new map without `key`, leaving `self` unchanged.
  #[must_use]
  pub fn remove(&self, key: i64) -> Self
  where
    V: Clone,
  {
    let Ok(index) = self.keys.binary_search(&key) else {
      return self.clone();
    };
    if self.keys.len() == 1 {
      return Self::empty();
    }
    let mut keys = self.keys.clone();
    let mut values = self.values.clone();
    keys.remove(index);
    values.remove(index);
    Self { keys, values }
  }
}

impl<V: Hash> Hash for ImmutableLongMap<V> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.keys.hash(state);
    self.values.0.hash(state);
  }
}

impl<V> Default for ImmutableLongMap<V> {
  fn default() -> Self {
    Self::empty()
  }
}

impl<V: fmt::Display> fmt::Display for ImmutableLongMap<V> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ImmutableLongMap(")?;
    for (index, (key, value)) in self.keys.iter().zip(self.values.iter()).enumerate() {
      if index > 0 {
        f.write_str(", ")?;
      }
      write!(f, "{key} -> {value}")?;
    }
    f.write_str(")")
  }
}
