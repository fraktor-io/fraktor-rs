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

use super::RoundRobinCursor;

#[test]
fn selects_in_order_and_wraps_to_the_first() {
  let mut cursor = RoundRobinCursor::new();
  assert_eq!(cursor.select(3), 0);
  assert_eq!(cursor.select(3), 1);
  assert_eq!(cursor.select(3), 2);
  assert_eq!(cursor.select(3), 0);
}

#[test]
fn removing_a_selected_routee_keeps_the_next_one() {
  let mut cursor = RoundRobinCursor::new();
  let all = ['a', 'b', 'c'];
  cursor.routees_updated(&[], &all);
  assert_eq!(cursor.select(3), 0);
  assert_eq!(cursor.select(3), 1);
  let b_removed = ['a', 'c'];
  cursor.routees_updated(&all, &b_removed);
  assert_eq!(b_removed[cursor.select(2)], 'c');
}

#[test]
fn a_change_after_the_cursor_keeps_its_position() {
  let mut cursor = RoundRobinCursor::new();
  let all = ['a', 'b', 'c', 'd'];
  cursor.routees_updated(&[], &all);
  assert_eq!(cursor.select(4), 0);
  cursor.routees_updated(&all, &['a', 'b', 'c']);
  assert_eq!(cursor.next_index(), 1);
}

#[test]
fn a_new_set_of_routees_starts_from_the_first_after_wrapping() {
  let mut cursor = RoundRobinCursor::new();
  let initial = ['a', 'b'];
  cursor.routees_updated(&[], &initial);
  assert_eq!(cursor.select(2), 0);
  assert_eq!(cursor.select(2), 1);
  assert_eq!(cursor.select(2), 0);
  let replaced = ['c', 'd'];
  cursor.routees_updated(&initial, &replaced);
  assert_eq!(replaced[cursor.select(2)], 'c');
}
