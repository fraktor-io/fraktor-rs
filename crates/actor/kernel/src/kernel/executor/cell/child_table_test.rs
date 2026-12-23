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

//! Unit tests for [`ChildTable`](super::ChildTable).

use alloc::vec::Vec;
use core::slice;

use super::{ChildRecord, ChildTable};
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
  },
  executor::NoOpBoundary,
  sync::Arc,
};
use fraktor_actor_kernel_domain::{actor::Address, supervision::RestartHistory};

fn child(name: &str) -> ActorRef {
  let parent = ActorPath::from_root(RootActorPath::new(Address::new("fraktor", "child-table"))).with_child("parent");
  next_actor_ref(parent.with_child(name), Arc::new(NoOpBoundary))
}

fn record(child: &ActorRef) -> ChildRecord {
  ChildRecord { child: child.clone(), history: RestartHistory::new(), spawn_strategy: None }
}

fn table(children: &[&ActorRef]) -> ChildTable {
  let mut table = ChildTable::default();
  for child in children {
    table.push(record(child));
  }
  table
}

fn children(table: &ChildTable) -> Vec<ActorRef> {
  table.iter().map(|record| record.child.clone()).collect()
}

#[test]
fn children_come_by_name_and_the_ones_that_share_a_name_by_creation() {
  let [b, a, twin, other_twin, c] = ["b", "a", "bb", "bb", "c"].map(child);
  let mut table = table(&[&b, &twin, &a, &c, &other_twin]);
  assert_eq!(children(&table), [a.clone(), b.clone(), twin.clone(), other_twin.clone(), c.clone()]);

  assert_eq!(table.remove(&twin).map(|record| record.child), Some(twin.clone()));
  assert_eq!(children(&table), [a, b, other_twin.clone(), c]);
  assert!(table.has_name("bb"), "the other child still holds the name");

  assert_eq!(table.remove(&other_twin).map(|record| record.child), Some(other_twin));
  assert!(!table.has_name("bb"));
}

#[test]
fn a_child_is_found_by_its_handle_and_not_by_its_name_alone() {
  let (earlier, later) = (child("a"), child("a"));
  let mut table = table(&[&later]);
  assert!(table.has_name("a"));
  assert!(!table.contains(&earlier));
  assert!(table.get(&earlier).is_none());
  assert!(table.get_mut(&earlier).is_none());
  assert!(table.remove(&earlier).is_none());
  assert_eq!(children(&table), slice::from_ref(&later), "a handle that is not in the table takes nothing out");

  assert!(table.contains(&later));
  assert!(!table.is_empty());
  assert!(table.remove(&later).is_some());
  assert!(table.is_empty());
  assert!(table.remove(&later).is_none());
}

#[test]
fn a_change_reaches_the_record_of_that_child_alone() {
  let (one, two) = (child("twin"), child("twin"));
  let mut table = table(&[&one, &two]);
  table.get_mut(&two).expect("the table holds the child").history.record_plain();
  let count = |child| table.get(child).map(|record| record.history.count());
  assert_eq!((count(&one), count(&two)), (Some(0), Some(1)));
}
