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

use super::{DoubleLinkedList, DoubleLinkedListError, NodeId};

mod double_linked_list_mbt_test;
mod list_model_test;
mod list_spec_test;

fn values(list: &DoubleLinkedList<&'static str>) -> Vec<&'static str> {
  list.forward_iter().filter_map(|node| list.get(node).copied()).collect()
}

// Every operation that takes an id refuses `stranger`, before it calls a
// closure of the caller.
fn assert_refused(list: &mut DoubleLinkedList<&'static str>, stranger: NodeId) {
  let refused = DoubleLinkedListError::NodeNotInList;
  let check = |_: &&'static str| -> bool { panic!("a refused id calls no closure") };
  let value = || -> &'static str { panic!("a refused id makes no new value") };
  assert_eq!(list.get(stranger), None);
  assert_eq!(list.get_mut(stranger), None);
  assert_eq!(list.get_previous(stranger), Err(refused));
  assert_eq!(list.get_next(stranger), Err(refused));
  assert_eq!(list.remove(stranger), Err(refused));
  assert_eq!(list.move_to_front(stranger), Err(refused));
  assert_eq!(list.move_to_back(stranger), Err(refused));
  assert_eq!(list.get_next_or_else_insert(stranger, check, value), Err(refused));
  assert_eq!(list.get_previous_or_else_insert(stranger, check, value), Err(refused));
  assert_eq!(list.find_next_or_else_insert(stranger, check, check, value), Err(refused));
  assert_eq!(list.find_previous_or_else_insert(stranger, check, check, value), Err(refused));
}

#[test]
fn remove_returns_the_value_and_a_removed_node_is_no_longer_in_the_list() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  let b = list.append("b");
  assert_eq!(list.remove(a), Ok("a"));
  assert_eq!(list.get(a), None);
  assert_eq!(list.get(b), Some(&"b"));
  assert_eq!(list.get_previous(b), Ok(None));
  assert_eq!(values(&list), ["b"]);
}

#[test]
fn a_removed_id_is_not_reused_by_a_later_insert() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  assert_eq!(list.remove(a), Ok("a"));
  let again = list.append("a");
  assert_ne!(again, a);
  assert_eq!(list.get(a), None);
}

#[test]
fn a_removed_node_is_refused_and_the_list_stays_as_it_is() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  list.append("b");
  assert_eq!(list.remove(a), Ok("a"));
  assert_refused(&mut list, a);
  assert_eq!(values(&list), ["b"]);
}

#[test]
fn previous_and_next_follow_the_links() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  let b = list.append("b");
  let c = list.append("c");
  assert_eq!((list.get_previous(a), list.get_next(a)), (Ok(None), Ok(Some(b))));
  assert_eq!((list.get_previous(b), list.get_next(b)), (Ok(Some(a)), Ok(Some(c))));
  assert_eq!((list.get_previous(c), list.get_next(c)), (Ok(Some(b)), Ok(None)));
  assert_eq!(list.move_to_front(c), Ok(c));
  assert_eq!((list.get_previous(c), list.get_next(c)), (Ok(None), Ok(Some(a))));
  assert_eq!((list.get_previous(b), list.get_next(b)), (Ok(Some(a)), Ok(None)));
}

#[test]
fn the_new_value_is_made_only_when_a_node_is_inserted() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  let b = list.append("b");
  let unused = || -> &'static str { panic!("an existing node was returned, so no new value is made") };
  assert_eq!(list.get_first_or_else_prepend(|value| *value == "a", unused), a);
  assert_eq!(list.get_last_or_else_append(|value| *value == "b", unused), b);
  assert_eq!(list.get_next_or_else_insert(a, |value| *value == "b", unused), Ok(b));
  assert_eq!(list.get_previous_or_else_insert(b, |value| *value == "a", unused), Ok(a));
  assert_eq!(values(&list), ["a", "b"]);
}

#[test]
fn find_stops_at_the_end_of_the_list_and_inserts_there() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a1");
  list.append("a2");
  let inserted = list.find_next_or_else_insert(a, |value| value.starts_with('a'), |_| false, || "b1");
  assert_eq!(list.get_last().ok_or(DoubleLinkedListError::NodeNotInList), inserted);
  let first = list.get_first().expect("not empty");
  let front = list.find_previous_or_else_insert(first, |_| true, |_| false, || "a0");
  assert_eq!(list.get_first().ok_or(DoubleLinkedListError::NodeNotInList), front);
  assert_eq!(values(&list), ["a0", "a1", "a2", "b1"]);
}

#[test]
fn get_mut_changes_the_value_in_place() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  *list.get_mut(a).expect("in the list") = "y";
  assert_eq!(values(&list), ["y"]);
}

#[test]
fn an_id_from_another_list_does_not_name_a_node_here() {
  let mut mine = DoubleLinkedList::new();
  let mut other = DoubleLinkedList::new();
  let foreign = other.append("other");
  let a = mine.append("a");
  assert_ne!(foreign, a);
  assert_eq!(mine.get(foreign), None);
  assert_eq!(mine.get_mut(foreign), None);
  assert_eq!(values(&mine), ["a"]);
}

#[test]
fn a_node_of_another_list_is_refused_and_the_list_stays_as_it_is() {
  let mut mine = DoubleLinkedList::new();
  let mut other = DoubleLinkedList::new();
  let foreign = other.append("other");
  mine.append("a");
  assert_refused(&mut mine, foreign);
  assert_eq!((values(&mine), values(&other)), (Vec::from(["a"]), Vec::from(["other"])));
}

#[test]
#[should_panic(expected = "a list allocates fewer than 2^64 nodes")]
fn allocating_past_u64_max_nodes_panics() {
  let mut list = DoubleLinkedList::new();
  list.arena.next_id = u64::MAX;
  list.append("overflow");
}

#[test]
fn removing_all_nodes_releases_arena_capacity_and_keeps_removed_ids_invalid() {
  let mut list = DoubleLinkedList::new();
  let ids: Vec<_> = (0..1024_u32).map(|value| list.append(value)).collect();
  assert!(list.arena.slots.capacity() >= 1024);

  for (value, &id) in (0..).zip(&ids) {
    assert_eq!(list.remove(id), Ok(value));
  }

  assert!(list.is_empty());
  assert!(list.arena.slots.is_empty());
  assert_eq!(list.arena.slots.capacity(), 0);
  assert!(list.arena.free_slots.is_empty());
  assert_eq!(list.arena.free_slots.capacity(), 0);

  let again = list.append(9999);
  assert_eq!(list.get(again), Some(&9999));
  for &old_id in &ids {
    assert_ne!(again, old_id);
    assert_eq!(list.get(old_id), None);
  }
}

#[test]
fn non_empty_list_reuses_free_slots_without_growing_arena() {
  let mut list = DoubleLinkedList::new();
  let a = list.append("a");
  let b = list.append("b");
  let c = list.append("c");
  let slots_len = list.arena.slots.len();

  assert_eq!(list.remove(b), Ok("b"));
  assert!(!list.is_empty());

  let d = list.append("d");
  assert_eq!(list.arena.slots.len(), slots_len);
  assert_ne!(d, b);
  assert_eq!(list.get(b), None);
  assert_eq!(list.forward_iter().collect::<Vec<_>>(), [a, c, d]);
}
