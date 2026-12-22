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

use super::ChildNames;

#[test]
fn names_follow_the_base64_digits_lowest_first() {
  let cases = [
    (0, "$a"),
    (1, "$b"),
    (25, "$z"),
    (26, "$A"),
    (51, "$Z"),
    (52, "$0"),
    (61, "$9"),
    (62, "$+"),
    (63, "$~"),
    (64, "$ab"),
    (65, "$bb"),
    (4095, "$~~"),
    (4096, "$aab"),
    (u64::MAX, "$~~~~~~~~~~p"),
  ];
  for (number, name) in cases {
    assert_eq!(ChildNames::child_name(number), name, "number {number}");
  }
}

#[test]
fn a_parent_counts_its_children_from_a() {
  let mut names = ChildNames::default();
  assert_eq!([names.next_child(), names.next_child(), names.next_child()], ["$a", "$b", "$c"]);
}

#[test]
fn function_references_share_the_numbers_of_the_children() {
  let mut names = ChildNames::default();
  assert_eq!(names.next_child(), "$a");
  assert_eq!(names.next_function_ref(), "$$b");
  assert_eq!(names.next_child(), "$c");
}

#[test]
fn a_pool_head_goes_on_after_its_first_routees() {
  let mut names = ChildNames::after(3);
  assert_eq!(names.next_child(), "$d");
}

#[cfg(feature = "test-support")]
#[test]
fn test_actors_take_a_double_dollar() {
  assert_eq!(ChildNames::test_actor_name(0), "$$a");
  assert_eq!(ChildNames::test_actor_name(64), "$$ab");
}
