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

//! Supplementary unit tests for [`Index`](super::Index).
//!
//! Mirrors `org.apache.pekko.util.Index`.
//!
//! These pin behaviours the ported spec does not exercise: comparator
//! equality (not `Eq`) decides set membership and the deduplication of
//! `values`, `remove_key` on a missing key returns `None`, and user code the
//! index calls (the comparator and the keys' and values' trait
//! implementations) may read the same index (#1283).

use crate::kernel::tests::dilated;
use alloc::{string::String, vec::Vec};

mod index_mbt_test;

use super::Index;

use core::cmp;
use std::panic;
#[test]
fn membership_uses_the_comparator_not_eq() {
  // The comparator compares absolute values, so 1 and -1 are the same member.
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.abs().cmp(&b.abs()));
  assert!(index.put("k".into(), 1));
  assert!(!index.put("k".into(), -1));
  assert_eq!(index.value_iterator(&"k".into()), Vec::from([1]));
  assert!(index.remove(&"k".into(), &-1));
  assert!(index.is_empty());
}

#[test]
fn values_deduplicates_by_the_comparator() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.abs().cmp(&b.abs()));
  index.put("a".into(), 1);
  index.put("b".into(), -1);
  index.put("b".into(), 2);
  // -1 is comparator-equal to the earlier 1, so it is dropped.
  assert_eq!(index.values(), Vec::from([1, 2]));
}

#[test]
fn remove_key_on_a_missing_key_returns_none() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.cmp(b));
  assert_eq!(index.remove_key(&"missing".into()), None);
  index.put("k".into(), 1);
  assert_eq!(index.remove_key(&"missing".into()), None);
  assert_eq!(index.remove_key(&"k".into()), Some(Vec::from([1])));
}

#[test]
fn snapshots_do_not_observe_later_writes() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.cmp(b));
  index.put("k".into(), 1);
  let snapshot = index.value_iterator(&"k".into());
  index.put("k".into(), 2);
  assert_eq!(snapshot, Vec::from([1]));
  assert_eq!(index.value_iterator(&"k".into()), Vec::from([1, 2]));
}

// Regression test for the PR #229 review: values and keys taken out by the
// remove methods and `clear` must be dropped after the lock is released, so
// a value whose `Drop` calls back into the same index does not deadlock on
// the non-reentrant spin lock. The watchdog turns a deadlock into a failure.
#[test]
fn removed_values_are_dropped_after_the_lock_is_released() {
  use std::{
    sync::{mpsc::channel, Arc, Weak},
    thread,
    time::Duration,
  };

  #[derive(Clone)]
  struct CallsBack {
    index: Weak<Index<String, CallsBack>>,
  }

  impl Drop for CallsBack {
    fn drop(&mut self) {
      if let Some(index) = self.index.upgrade() {
        let _ = index.is_empty();
      }
    }
  }

  let (sender, receiver) = channel();
  thread::spawn(move || {
    let index = Arc::new(Index::new(4, |a: &CallsBack, b: &CallsBack| {
      let _ = (a, b);
      cmp::Ordering::Equal
    }));
    let weak = Arc::downgrade(&index);
    index.put("k".into(), CallsBack { index: weak.clone() });
    assert!(index.remove(&"k".into(), &CallsBack { index: weak.clone() }));
    index.put("k".into(), CallsBack { index: weak.clone() });
    index.remove_value(&CallsBack { index: weak.clone() });
    index.put("k".into(), CallsBack { index: weak.clone() });
    assert!(index.remove_key(&"k".into()).is_some());
    index.put("k".into(), CallsBack { index: weak });
    index.clear();
    let _ = sender.send(());
  });
  receiver.recv_timeout(dilated(Duration::from_secs(30))).expect("a removed value was dropped under the lock");
}

/// Runs `scenario` on a thread of its own and fails when it does not finish
/// within 30 seconds, so that a spin on a lock the scenario already holds
/// fails instead of hanging.
fn finishes(scenario: impl FnOnce() + Send + 'static) {
  use std::{
    sync::mpsc::{channel, RecvTimeoutError},
    thread,
    time::Duration,
  };

  let (sender, receiver) = channel();
  thread::spawn(move || {
    let outcome = panic::catch_unwind(panic::AssertUnwindSafe(scenario));
    let _ = sender.send(outcome);
  });
  match receiver.recv_timeout(dilated(Duration::from_secs(30))) {
    | Ok(Ok(())) => {},
    | Ok(Err(payload)) => panic::resume_unwind(payload),
    | Err(RecvTimeoutError::Timeout) => panic!("the index did not return within 30 seconds"),
    | Err(RecvTimeoutError::Disconnected) => panic!("the scenario thread ended without a result"),
  }
}

/// Keys and values whose trait implementations, and a comparator, that read
/// the index they are in. Only the hook a test names reads, and it counts
/// the reads that came back.
mod reads_back {
  use core::{
    cmp::Ordering,
    sync::atomic::{AtomicUsize, Ordering as AtomicOrdering},
  };
  use std::sync::{Arc, OnceLock, Weak};

  use super::super::Index;

  /// The user code that reads the index.
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub(super) enum Hook {
    Comparator,
    KeyOrd,
    KeyClone,
    ValueClone,
  }

  /// The index the probes read, the hook that reads it, and how many reads
  /// came back.
  pub(super) struct Target {
    index: OnceLock<Weak<Index<Probe, Probe>>>,
    hook: Hook,
    pub(super) reads: AtomicUsize,
  }

  impl Target {
    pub(super) fn new(hook: Hook) -> Arc<Self> {
      Arc::new(Self { index: OnceLock::new(), hook, reads: AtomicUsize::new(0) })
    }

    fn read(&self, from: Hook) {
      if from != self.hook {
        return;
      }
      if let Some(index) = self.index.get().and_then(Weak::upgrade) {
        let _ = index.is_empty();
        self.reads.fetch_add(1, AtomicOrdering::SeqCst);
      }
    }
  }

  /// A key (`key` is true) or a value of the probed index.
  pub(super) struct Probe {
    pub(super) id: u8,
    pub(super) key: bool,
    pub(super) target: Arc<Target>,
  }

  impl Clone for Probe {
    fn clone(&self) -> Self {
      self.target.read(if self.key { Hook::KeyClone } else { Hook::ValueClone });
      Self { id: self.id, key: self.key, target: Arc::clone(&self.target) }
    }
  }

  impl PartialEq for Probe {
    fn eq(&self, other: &Self) -> bool {
      self.target.read(Hook::KeyOrd);
      self.id == other.id
    }
  }

  impl Eq for Probe {}

  impl PartialOrd for Probe {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
      Some(self.cmp(other))
    }
  }

  impl Ord for Probe {
    fn cmp(&self, other: &Self) -> Ordering {
      self.target.read(Hook::KeyOrd);
      self.id.cmp(&other.id)
    }
  }

  /// An index of probes whose comparator reads the index when `target`'s
  /// hook is the comparator.
  pub(super) fn index(target: &Arc<Target>) -> Arc<Index<Probe, Probe>> {
    let in_comparator = Arc::clone(target);
    let index = Arc::new(Index::new(4, move |a: &Probe, b: &Probe| {
      in_comparator.read(Hook::Comparator);
      a.id.cmp(&b.id)
    }));
    assert!(target.index.set(Arc::downgrade(&index)).is_ok(), "the target is set once");
    index
  }
}

/// Calls every method of an index whose `hook` reads the same index, and
/// checks the answers and that the hook did read.
fn every_method_returns_when(hook: reads_back::Hook) {
  finishes(move || {
    use std::sync::Arc;

    use reads_back::{Probe, Target};

    let target = Target::new(hook);
    let index = reads_back::index(&target);
    let key = |id: u8| Probe { id, key: true, target: Arc::clone(&target) };
    let value = |id: u8| Probe { id, key: false, target: Arc::clone(&target) };

    assert!(index.put(key(1), value(10)));
    assert!(index.put(key(1), value(20)));
    assert!(!index.put(key(1), value(20)));
    assert!(index.put(key(2), value(10)));
    assert_eq!(index.value_iterator(&key(1)).iter().map(|value| value.id).collect::<Vec<_>>(), [10, 20]);
    assert_eq!(index.values().iter().map(|value| value.id).collect::<Vec<_>>(), [10, 20]);
    assert_eq!(index.keys().iter().map(|key| key.id).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(index.find_value(&key(1), |value| value.id == 20).map(|value| value.id), Some(20));
    let mut pairs = Vec::new();
    index.for_each(|key, value| pairs.push((key.id, value.id)));
    assert_eq!(pairs, [(1, 10), (1, 20), (2, 10)]);
    assert!(index.remove(&key(1), &value(10)));
    index.remove_value(&value(10));
    assert_eq!(
      index.remove_key(&key(1)).map(|values| values.iter().map(|value| value.id).collect::<Vec<_>>()),
      Some(Vec::from([20]))
    );
    assert!(index.is_empty());
    index.put(key(3), value(30));
    index.clear();
    assert!(index.is_empty());
    assert!(target.reads.load(core::sync::atomic::Ordering::SeqCst) > 0, "the {hook:?} hook read the index");
  });
}

// #1283: each kind of user code the index calls reads the same index from
// inside every method. Before the fix each ran under the index's lock, and
// the read spun on it forever.
#[test]
fn the_comparator_may_read_the_same_index() {
  every_method_returns_when(reads_back::Hook::Comparator);
}

#[test]
fn the_keys_ord_may_read_the_same_index() {
  every_method_returns_when(reads_back::Hook::KeyOrd);
}

#[test]
fn the_keys_clone_may_read_the_same_index() {
  every_method_returns_when(reads_back::Hook::KeyClone);
}

#[test]
fn the_values_clone_may_read_the_same_index() {
  every_method_returns_when(reads_back::Hook::ValueClone);
}

// A replaced table releases the values it held once the call that replaced
// it returns, so the index keeps no stale table alive; the writers need no
// `Clone` of the values.
#[test]
fn replaced_tables_release_their_values() {
  use std::sync::{Arc, Weak};

  struct Token(Arc<u8>);

  fn token(id: u8) -> (Weak<u8>, Token) {
    let id = Arc::new(id);
    (Arc::downgrade(&id), Token(id))
  }

  let index: Index<u8, Token> = Index::new(4, |a: &Token, b: &Token| a.0.cmp(&b.0));
  let (kept, value) = token(1);
  assert!(index.put(1, value));
  let (duplicate, value) = token(1);
  assert!(!index.put(1, value));
  assert!(duplicate.upgrade().is_none(), "a rejected duplicate is released");
  assert!(index.remove(&1, &Token(Arc::new(1))));
  assert!(kept.upgrade().is_none(), "a removed value is released");
  let (kept, value) = token(2);
  index.put(1, value);
  index.remove_value(&Token(Arc::new(2)));
  assert!(kept.upgrade().is_none(), "a value removed from every key is released");
  let (kept, value) = token(3);
  index.put(2, value);
  index.clear();
  assert!(kept.upgrade().is_none(), "a cleared value is released");
}

// #1283: a write from the comparator is published, and the enclosing write
// runs again on the table that includes it, so neither is lost.
#[test]
fn a_write_from_the_comparator_is_kept_and_the_enclosing_write_runs_again() {
  finishes(|| {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, OnceLock, Weak};

    let slot: Arc<OnceLock<Weak<Index<i32, i32>>>> = Arc::new(OnceLock::new());
    let in_comparator = Arc::clone(&slot);
    let written = AtomicBool::new(false);
    let index = Arc::new(Index::new(4, move |a: &i32, b: &i32| {
      if let Some(index) = in_comparator.get().and_then(Weak::upgrade) {
        if !written.swap(true, Ordering::SeqCst) {
          index.put(2, 99);
        }
      }
      a.cmp(b)
    }));
    index.put(1, 10);
    assert!(slot.set(Arc::downgrade(&index)).is_ok());
    assert!(index.put(1, 20));
    assert_eq!(index.value_iterator(&1), [10, 20]);
    assert_eq!(index.value_iterator(&2), [99]);
  });
}

// #1340: `for_each` and `find_value` hand their closures clones, so a value
// with interior mutability cannot be changed in the index through them.
#[test]
fn closures_receive_clones_not_the_stored_values() {
  use core::cell::Cell;

  let index: Index<u8, Cell<u8>> = Index::new(4, |a: &Cell<u8>, b: &Cell<u8>| a.get().cmp(&b.get()));
  index.put(1, Cell::new(10));
  index.put(1, Cell::new(20));
  index.for_each(|_, value| value.set(99));
  let found = index.find_value(&1, |value| {
    value.set(98);
    true
  });
  assert_eq!(found.map(|value| value.get()), Some(98));
  assert_eq!(index.value_iterator(&1).iter().map(Cell::get).collect::<Vec<_>>(), [10, 20]);
}

// #1340: `remove_key` clones the values before it publishes the removal, so
// a `Clone` that panics leaves the key and its values in the index.
#[test]
fn a_panicking_clone_leaves_the_key_in_place() {
  use core::sync::atomic::{AtomicBool, Ordering};
  use std::sync::Arc;

  struct Fragile {
    id: u8,
    panics: Arc<AtomicBool>,
  }

  impl Clone for Fragile {
    fn clone(&self) -> Self {
      assert!(!self.panics.load(Ordering::SeqCst), "the clone panics");
      Self { id: self.id, panics: Arc::clone(&self.panics) }
    }
  }

  let panics = Arc::new(AtomicBool::new(false));
  let index: Index<u8, Fragile> = Index::new(4, |a: &Fragile, b: &Fragile| a.id.cmp(&b.id));
  index.put(1, Fragile { id: 10, panics: Arc::clone(&panics) });
  panics.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| index.remove_key(&1)));
  assert!(outcome.is_err(), "the clone panicked");
  panics.store(false, Ordering::SeqCst);
  assert_eq!(
    index.remove_key(&1).map(|values| values.iter().map(|value| value.id).collect::<Vec<_>>()),
    Some(Vec::from([10]))
  );
}
