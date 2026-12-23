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

//! The six cases of Pekko's `SystemMessageListSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/dispatch/sysmsg/SystemMessageListSpec.scala`),
//! on the lists that mirror `LatestFirstSystemMessageList` and
//! `EarliestFirstSystemMessageList`.

use core::ptr;
use std::vec::Vec;

use super::list_of;
use crate::kernel::sync::atomic_list::{AtomicList, ListNode, NONE};

#[test]
fn system_message_list_must_handle_empty_lists_correctly() {
  let list = AtomicList::<u32>::new();
  assert_eq!(list.front(), NONE);
  assert!(list.take().next().is_none());
  assert!(list.take().reversed().is_empty());
}

#[test]
fn system_message_list_must_be_able_to_append_messages() {
  let address_of = |node: &ListNode<u32>| ptr::from_ref(node).addr();
  let list = list_of(0..=2);
  let front = list.front();
  let nodes: Vec<_> = list.take().collect();
  assert_eq!(nodes.iter().map(|node| node.value).collect::<Vec<_>>(), [2, 1, 0]);
  assert_eq!(front, address_of(&nodes[0]));
  assert_eq!(nodes[0].linked_to(), address_of(&nodes[1]));
  assert_eq!(nodes[1].linked_to(), address_of(&nodes[2]));
  assert_eq!(nodes[2].linked_to(), NONE);
}

#[test]
fn system_message_list_must_be_able_to_deconstruct_head_and_tail() {
  let mut list = list_of(0..=2).take();
  for message in [2, 1, 0] {
    assert_eq!(list.next().map(|node| node.value), Some(message));
  }
  assert!(list.next().is_none());
}

#[test]
fn system_message_list_must_properly_report_size_and_emptyness() {
  for size in (0..=3).rev() {
    let mut list = list_of(0..=2).take().reversed();
    for _ in size..3 {
      assert!(list.next().is_some());
    }
    assert_eq!(list.is_empty(), size == 0);
    assert_eq!(list.count(), size);
  }
}

#[test]
fn system_message_list_must_properly_reverse_contents() {
  let reversed = list_of(0..=2).take().reversed();
  assert!(!reversed.is_empty());
  assert_eq!(reversed.collect::<Vec<_>>(), [0, 1, 2]);
}

#[test]
fn earliest_first_system_message_list_must_properly_prepend_reversed_message_lists_to_the_front() {
  let prepended = |rest: &[u32], earlier: &[u32]| {
    let rest = list_of(rest.iter().copied()).take().reversed();
    let earlier = list_of(earlier.iter().copied()).take();
    rest.reverse_prepend(earlier).collect::<Vec<_>>()
  };
  assert_eq!(prepended(&[3, 4, 5], &[0, 1, 2]), [0, 1, 2, 3, 4, 5]);
  assert!(prepended(&[], &[]).is_empty());
  assert_eq!(prepended(&[], &[0]), [0]);
  assert_eq!(prepended(&[0], &[]), [0]);
}
