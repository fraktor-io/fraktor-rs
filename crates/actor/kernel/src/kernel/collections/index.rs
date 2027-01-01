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

//! A concurrent multi-map from keys to comparator-ordered sets of values.
//!
//! Mirrors `org.apache.pekko.util.Index`.

mod concurrent_multi_map;
#[cfg(test)]
mod index_mbt_test;

pub use concurrent_multi_map::ConcurrentMultiMap;

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
use core::{cmp::Ordering, mem};

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use crate::kernel::user_value::UserValue;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "index_test.rs"]
mod tests;

/// A thread-safe multi-map from keys to sets of values.
///
/// Mirrors `org.apache.pekko.util.Index`, a public class that Pekko's
/// `ConcurrentMultiMap` extends. Each key maps to a
/// set of values ordered by the comparator given to [`new`](Self::new); two
/// values are the same set member when the comparator calls them equal, which
/// need not agree with `Eq`.
///
/// The index publishes immutable tables. The lock guards only the pointer to
/// the current table: under it a method copies that pointer, or replaces it,
/// and nothing else. Every lookup, comparison, `Clone` and `Drop` of a key or
/// value runs outside the lock, on a snapshot. So the comparator, the keys'
/// `Ord`, `PartialEq` and `Clone`, the values' `Clone`, the values' and keys'
/// `Drop`, and the closures of [`for_each`](Self::for_each) and
/// [`find_value`](Self::find_value) may all call back into the same `Index`;
/// a read from them observes the snapshot it was given or a later table. The
/// closures receive clones, never the stored keys and values.
///
/// A write that changes the index builds the next table from its snapshot and
/// publishes it only if no other write was published since it took the
/// snapshot; otherwise it takes a new snapshot and runs again, as the
/// original's `put` spins. A write that changes nothing (a duplicate `put`, or
/// a `remove` of a missing value) answers from its snapshot and publishes
/// nothing. So a write made from the comparator makes the enclosing write run
/// again only when the enclosing write changes the index.
///
/// `Index` is not `Clone`: share one instance between threads through an
/// `Arc`. The `map_size` given to [`new`](Self::new) is only a capacity hint,
/// as in the original; it is not observable.
pub struct Index<K, V> {
  table: LockCell<Arc<Table<K, V>>>,
  comparator: Box<Comparator<V>>,
  map_size: usize,
}

/// One published state of an [`Index`]: each key with its values in
/// comparator order. A published table is never changed.
type Table<K, V> = DropOneByOne<BTreeMap<Arc<K>, Arc<DropOneByOne<Vec<Arc<V>>>>>>;

/// The comparator an Index orders and deduplicates its values by.
type Comparator<V> = dyn Fn(&V, &V) -> Ordering + Send + Sync;

impl<K, V> Index<K, V> {
  /// Creates an empty index.
  ///
  /// `map_size` is a capacity hint, as in the original; `comparator` orders
  /// each key's values and decides when two values are the same set member.
  pub fn new<F>(map_size: usize, comparator: F) -> Self
  where
    F: Fn(&V, &V) -> Ordering + Send + Sync + 'static,
  {
    let table = LockCell::new(SpinLockFactory.new_lock(), "Index::table", Arc::new(Table::default()));
    Self { table, comparator: Box::new(comparator), map_size }
  }

  /// Returns the capacity hint this index was created with.
  #[must_use]
  pub const fn map_size_hint(&self) -> usize {
    self.map_size
  }

  /// Removes every key and value.
  ///
  /// The removed keys and values are dropped after the lock is released.
  pub fn clear(&self) {
    let empty = Arc::new(Table::default());
    let taken = self.table.with(|table| mem::replace(table, empty));
    drop(taken);
  }

  /// Returns whether the index holds no key.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.snapshot().is_empty()
  }

  /// Returns the current table. Under the lock only the pointer is copied.
  fn snapshot(&self) -> Arc<Table<K, V>> {
    self.table.with(|table| Arc::clone(table))
  }

  /// Publishes `next` in place of `seen` when `seen` is still the current
  /// table, and answers whether it did. The replaced table, or `next` when
  /// another write was published since `seen`, is dropped after the lock is
  /// released.
  fn publish(&self, seen: &Arc<Table<K, V>>, next: Arc<Table<K, V>>) -> bool {
    let outcome =
      self.table.with(|current| if Arc::ptr_eq(current, seen) { Ok(mem::replace(current, next)) } else { Err(next) });
    let published = outcome.is_ok();
    drop(outcome);
    published
  }

  /// Runs `change` on a snapshot until its next table is published, or until
  /// it answers no next table, and answers its outcome.
  fn write<R>(&self, mut change: impl FnMut(&Table<K, V>) -> (R, Option<Table<K, V>>)) -> R {
    loop {
      let seen = self.snapshot();
      let (outcome, next) = change(&seen);
      let Some(next) = next else {
        return outcome;
      };
      if self.publish(&seen, Arc::new(next)) {
        return outcome;
      }
    }
  }

  /// Finds `value` among `values` by the comparator.
  fn position(&self, values: &[Arc<V>], value: &V) -> Result<usize, usize> {
    values.binary_search_by(|candidate| (self.comparator)(candidate, value))
  }
}

impl<K: Ord, V> Index<K, V> {
  /// Adds `value` to the set of `key` and returns whether it was new.
  ///
  /// A rejected duplicate is dropped after the lock is released.
  pub fn put(&self, key: K, value: V) -> bool {
    // A rejected duplicate drops both in one go.
    let key = UserValue::new(Arc::new(key));
    let value = UserValue::new(Arc::new(value));
    self.write(|table| {
      let values = table.get(&**key).map_or(&[][..], |values| values.as_slice());
      match self.position(values, &value) {
        | Ok(_) => (false, None),
        | Err(position) => {
          let mut next_values = values.to_vec();
          next_values.insert(position, Arc::clone(&value));
          let mut next = table.clone();
          next.insert(Arc::clone(&key), Arc::new(DropOneByOne(next_values)));
          (true, Some(next))
        },
      }
    })
  }

  /// Removes `value` from the set of `key` and returns whether it was there.
  ///
  /// A key whose set becomes empty is dropped, as in the original. The removed
  /// value is dropped after the lock is released.
  pub fn remove(&self, key: &K, value: &V) -> bool {
    self.write(|table| {
      let Some(values) = table.get(key) else {
        return (false, None);
      };
      let Ok(position) = self.position(values, value) else {
        return (false, None);
      };
      let mut next = table.clone();
      without_position(&mut next, key, values, position);
      (true, Some(next))
    })
  }

  /// Removes `value` from the set of every key.
  ///
  /// Keys whose sets become empty are dropped, as in the original.
  pub fn remove_value(&self, value: &V) {
    self.write(|table| {
      let mut next: Option<Table<K, V>> = None;
      for (key, values) in table.iter() {
        if let Ok(position) = self.position(values, value) {
          without_position(next.get_or_insert_with(|| table.clone()), key, values, position);
        }
      }
      ((), next)
    });
  }
}

impl<K: Ord, V: Clone> Index<K, V> {
  /// Removes `key` with all its values and returns them in comparator order,
  /// or `None` when the key was not present.
  ///
  /// The original's `remove(key)` returns a copy of the removed values as an
  /// `Option[Iterable[V]]`; the port returns clones of them as a sorted `Vec`,
  /// made outside the lock.
  pub fn remove_key(&self, key: &K) -> Option<Vec<V>> {
    // The values are cloned before the removal is published, so a panicking
    // `Clone` leaves the key in place.
    self.write(|table| match table.get(key) {
      | None => (None, None),
      | Some(values) => {
        let removed = clones(values);
        let mut next = table.clone();
        next.remove(key);
        (Some(removed), Some(next))
      },
    })
  }

  /// Returns a snapshot of the values of `key`, in comparator order.
  ///
  /// The original returns a live iterator over the weakly consistent
  /// `ConcurrentHashMap` view; the port returns clones of the values of one
  /// published table, so later writes do not appear in it.
  #[must_use]
  pub fn value_iterator(&self, key: &K) -> Vec<V> {
    let table = self.snapshot();
    table.get(key).map_or_else(Vec::new, |values| clones(values))
  }

  /// Returns every value in the index, deduplicated by comparator equality.
  ///
  /// The original collects the values into a `Set` by `equals`; the port has
  /// no `Eq` bound, so it deduplicates by the comparator instead. When the
  /// comparator agrees with `Eq` the results agree; when it does not, a value
  /// that is comparator-equal to an earlier one is dropped even if `Eq` would
  /// keep both. Values come out grouped by key in key order, each group in
  /// comparator order.
  #[must_use]
  pub fn values(&self) -> Vec<V> {
    let table = self.snapshot();
    let mut out: Vec<V> = Vec::new();
    for value in table.values().flat_map(|values| values.iter()) {
      if !out.iter().any(|existing| (self.comparator)(existing, value) == Ordering::Equal) {
        out.push(V::clone(value));
      }
    }
    out
  }

  /// Returns the first value of `key`, in comparator order, for which `f`
  /// returns `true`, or `None`.
  ///
  /// `f` runs on clones of the values of one published table, outside the
  /// lock, so it may call back into this index; it observes that table, not
  /// later writes.
  pub fn find_value<F>(&self, key: &K, mut f: F) -> Option<V>
  where
    F: FnMut(&V) -> bool,
  {
    let table = self.snapshot();
    table.get(key)?.iter().find_map(|value| {
      let candidate = UserValue::new(V::clone(value));
      f(&candidate).then(|| candidate.into_inner())
    })
  }
}

impl<K: Ord + Clone, V> Index<K, V> {
  /// Returns a snapshot of the keys, in key order.
  ///
  /// The original returns the keys as a `Set`; the port returns them as a
  /// `Vec`.
  #[must_use]
  pub fn keys(&self) -> Vec<K> {
    let table = self.snapshot();
    table.keys().map(|key| K::clone(key)).collect()
  }
}

impl<K: Clone, V: Clone> Index<K, V> {
  /// Calls `f` once for every key-value pair of one published table.
  ///
  /// `f` runs outside the lock on clones of the pairs, so it may call back
  /// into this index; it observes that table, not later writes. Pairs come
  /// out grouped by key in key order, each group in comparator order; the
  /// original's order is unspecified.
  pub fn for_each<F>(&self, mut f: F)
  where
    F: FnMut(&K, &V),
  {
    let table = self.snapshot();
    for (key, values) in table.iter() {
      for value in values.iter() {
        let key = UserValue::new(K::clone(key));
        f(&key, &UserValue::new(V::clone(value)));
      }
    }
  }
}

/// Clones the values of one set, in comparator order.
fn clones<V: Clone>(values: &[Arc<V>]) -> Vec<V> {
  values.iter().map(|value| V::clone(value)).collect()
}

/// Removes the value at `position` of `values`, the set of `key` in the
/// table `next` was copied from, from `next`; drops `key` when its set
/// becomes empty.
fn without_position<K: Ord, V>(next: &mut Table<K, V>, key: &K, values: &[Arc<V>], position: usize) {
  if values.len() == 1 {
    next.remove(key);
  } else {
    let mut remaining = values.to_vec();
    remaining.remove(position);
    if let Some(slot) = next.get_mut(key) {
      *slot = Arc::new(DropOneByOne(remaining));
    }
  }
}
