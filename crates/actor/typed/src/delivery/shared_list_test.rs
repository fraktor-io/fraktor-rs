// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`SharedList`](super::SharedList).

use alloc::{sync::Arc, vec::Vec};

use super::SharedList;

fn list(entries: impl IntoIterator<Item = u64>) -> SharedList<u64> {
  let mut list = SharedList::new();
  for entry in entries {
    list.push(entry);
  }
  list
}

fn entries(list: &SharedList<u64>) -> Vec<u64> {
  list.oldest_first().into_iter().copied().collect()
}

#[test]
fn the_oldest_entry_follows_pushes_and_trims() {
  let mut list = SharedList::new();
  assert!(list.is_empty());
  assert_eq!(list.oldest(), None);
  for entry in 1..=4 {
    list.push(entry);
    assert_eq!(list.oldest(), Some(&1));
  }

  list.retain(|entry| *entry > 2);
  assert_eq!(list.oldest(), Some(&3));
  assert_eq!(entries(&list), [3, 4]);

  list.retain(|entry| *entry > 4);
  assert!(list.is_empty());
  assert_eq!(list.oldest(), None);

  list.push(5);
  list.push(6);
  assert_eq!(list.oldest(), Some(&5));
  assert_eq!(entries(&list), [5, 6]);
}

#[test]
fn clones_keep_their_own_ends() {
  let original = list([1, 2]);
  let mut trimmed = original.clone();
  trimmed.retain(|entry| *entry > 1);
  let mut longer = original.clone();
  longer.push(3);

  assert_eq!((original.oldest(), entries(&original)), (Some(&1), [1, 2].into()));
  assert_eq!((trimmed.oldest(), entries(&trimmed)), (Some(&2), [2].into()));
  assert_eq!((longer.oldest(), entries(&longer)), (Some(&1), [1, 2, 3].into()));
}

/// With the links cut behind the latest entry, a lookup that walks them stops at that entry.
#[test]
fn the_oldest_entry_is_found_without_a_walk() {
  let mut list = list(1..=3);
  let ends = list.ends.as_mut().expect("the list has entries");
  Arc::get_mut(&mut ends.latest).expect("no clone shares the latest entry").previous = None;

  assert_eq!(entries(&list), [3], "a walk reaches only the latest entry");
  assert_eq!(list.oldest(), Some(&1));
}

#[test]
fn a_long_list_is_freed_without_nested_drops() {
  let entry = Arc::new(());
  let mut list = SharedList::new();
  for _ in 0..200_000 {
    list.push(Arc::clone(&entry));
  }
  drop(list);
  assert_eq!(Arc::strong_count(&entry), 1);
}
