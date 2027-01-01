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

//! What creations give up while they hold the creation lock of `DefaultFailureDetectorRegistry`.
//!
//! On the JVM an old table is garbage. Here the last user of a detector runs its destructor, and that one may
//! wait for a thread that needs the lock.

use alloc::{collections::BTreeMap, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{Arc, LockCell};

/// The detectors of the resources `K`, which a registry replaces as a whole.
pub(super) type Table<K, D> = DropOneByOne<BTreeMap<K, Arc<D>>>;

/// Keeps tables and detectors until the outermost creation has left the creation lock.
pub(super) struct CreationLeftovers<K, D> {
  state: LockCell<State<K, D>>,
}

/// How many creations run, one inside the other, and what they keep.
struct State<K, D> {
  creations: usize,
  kept: Kept<K, D>,
}

/// Tables and detectors that may have no other user.
pub(super) struct Kept<K, D> {
  tables: DropOneByOne<Vec<Arc<Table<K, D>>>>,
  detectors: DropOneByOne<Vec<Arc<D>>>,
}

impl<K, D> Kept<K, D> {
  pub(super) const fn new() -> Self {
    Self { tables: DropOneByOne(Vec::new()), detectors: DropOneByOne(Vec::new()) }
  }

  /// Keeps `table`, and returns it for use.
  pub(super) fn table(&mut self, table: Arc<Table<K, D>>) -> Arc<Table<K, D>> {
    self.tables.push(Arc::clone(&table));
    table
  }

  /// Keeps `detector`, and lends it for use.
  pub(super) fn detector(&mut self, detector: D) -> &mut Arc<D> {
    let last = self.detectors.len();
    self.detectors.push(Arc::new(detector));
    &mut self.detectors[last]
  }

  fn append(&mut self, other: &mut Self) {
    self.tables.append(&mut other.tables);
    self.detectors.append(&mut other.detectors);
  }
}

impl<K, D> CreationLeftovers<K, D> {
  pub(super) fn new() -> Self {
    Self { state: LockCell::new(SpinLockFactory.new_lock(), State { creations: 0, kept: Kept::new() }) }
  }

  /// Starts a creation. The caller holds the creation lock until the creation is dropped, and frees
  /// `after_the_lock` when it has left the lock.
  pub(super) fn creation<'a>(&'a self, after_the_lock: &'a mut Kept<K, D>) -> Creation<'a, K, D> {
    self.state.with(|state| state.creations += 1);
    Creation { leftovers: self, kept: Kept::new(), after_the_lock }
  }

  /// Frees `table`, or leaves that to the creation that runs. The caller may be code that this creation
  /// called, and then the lock is held.
  pub(super) fn release(&self, table: Arc<Table<K, D>>) {
    let mut table = Some(table);
    self.state.with(|state| {
      if state.creations > 0 {
        state.kept.tables.extend(table.take());
      }
    });
  }
}

/// A creation that runs. It ends when it is dropped, by a panic too.
pub(super) struct Creation<'a, K, D> {
  leftovers: &'a CreationLeftovers<K, D>,
  /// What this creation must not free itself.
  pub(super) kept: Kept<K, D>,
  after_the_lock: &'a mut Kept<K, D>,
}

impl<K, D> Drop for Creation<'_, K, D> {
  /// Hands everything out of the lock if this is the outermost creation.
  fn drop(&mut self) {
    let kept = &mut self.kept;
    let outermost = self.leftovers.state.with(|state| {
      state.kept.append(kept);
      state.creations -= 1;
      (state.creations == 0).then(|| mem::replace(&mut state.kept, Kept::new()))
    });
    if let Some(mut all) = outermost {
      self.after_the_lock.append(&mut all);
    }
  }
}
