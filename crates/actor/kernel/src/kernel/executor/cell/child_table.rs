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

//! The children of one parent, by name.

use alloc::collections::btree_map::Entry;
use alloc::collections::BTreeMap;
use alloc::vec;
use alloc::vec::Vec;

use crate::kernel::actor::actor_path::ElementName;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel_domain::supervision::RestartHistory;

#[cfg(test)]
#[path = "child_table_test.rs"]
mod tests;

/// What a parent's table keeps of one child (Pekko's `ChildRestartStats`
/// together with the strategy the child was started under).
#[derive(Clone)]
pub(in super::super) struct ChildRecord {
  /// The child's handle, with its identifier and generation.
  pub(in super::super) child: ActorRef,
  /// The restarts the child has used, which the parent's decision reads
  /// and a granted restart adds to.
  pub(in super::super) history: RestartHistory,
  /// The strategy the child was started under, or `None` when it
  /// inherits the parent's.
  pub(in super::super) spawn_strategy: Option<SupervisorStrategy>,
}

/// The children of one parent, by name.
///
/// Pekko's `ChildrenContainer` keeps the children in an immutable `TreeMap`
/// by name and finds a child of a handle under the name in its path
/// (`dungeon/ChildrenContainer.scala:120-135`). The table does the same. Pekko
/// gives a name to one child at a time; a child whose creation did not reserve
/// its name may share it here, and the ones that share a name keep the order
/// they were created in.
///
/// A handle is in the table at most once: every child is recorded once, at
/// its creation, under a handle with a new identifier.
#[derive(Default)]
pub(in super::super) struct ChildTable {
  /// The records under each name, the oldest first. No list is empty.
  by_name: BTreeMap<ElementName, Vec<ChildRecord>>,
}

impl ChildTable {
  /// Records `record` under the name of its child, after every child already
  /// in the table that holds the same name.
  pub(in super::super) fn push(&mut self, record: ChildRecord) {
    debug_assert!(!self.contains(&record.child), "a child is recorded once");
    match self.by_name.entry(ElementName::of(record.child.path())) {
      | Entry::Vacant(name) => {
        name.insert(vec![record]);
      },
      | Entry::Occupied(mut name) => name.get_mut().push(record),
    }
  }

  /// Returns whether the table holds `child`.
  pub(in super::super) fn contains(&self, child: &ActorRef) -> bool {
    self.get(child).is_some()
  }

  /// Returns whether a child in the table holds `name`.
  pub(in super::super) fn has_name(&self, name: &str) -> bool {
    self.by_name.contains_key(name)
  }

  /// Returns the first child record registered under `name`, if any.
  pub(in super::super) fn first_by_name(&self, name: &ElementName) -> Option<&ChildRecord> {
    self.by_name.get(name)?.first()
  }

  /// Returns whether the table holds no child.
  pub(in super::super) fn is_empty(&self) -> bool {
    self.by_name.is_empty()
  }

  /// Returns the record of `child`, when the table holds it.
  pub(in super::super) fn get(&self, child: &ActorRef) -> Option<&ChildRecord> {
    self.by_name.get(&ElementName::of(child.path()))?.iter().find(|record| record.child.key() == child.key())
  }

  /// Returns the record of `child` to change, when the table holds it.
  pub(in super::super) fn get_mut(&mut self, child: &ActorRef) -> Option<&mut ChildRecord> {
    self.by_name.get_mut(&ElementName::of(child.path()))?.iter_mut().find(|record| record.child.key() == child.key())
  }

  /// Takes the record of `child` out of the table, when the table holds it.
  pub(in super::super) fn remove(&mut self, child: &ActorRef) -> Option<ChildRecord> {
    let Entry::Occupied(mut name) = self.by_name.entry(ElementName::of(child.path())) else {
      return None;
    };
    let records = name.get_mut();
    let index = records.iter().position(|record| record.child.key() == child.key())?;
    let record = records.remove(index);
    if records.is_empty() {
      name.remove();
    }
    Some(record)
  }

  /// Returns the records by name, as Pekko's `children` walks the `TreeMap`
  /// (`dungeon/ChildrenContainer.scala:134-138`).
  pub(in super::super) fn iter(&self) -> impl Iterator<Item = &ChildRecord> {
    self.by_name.values().flatten()
  }
}
