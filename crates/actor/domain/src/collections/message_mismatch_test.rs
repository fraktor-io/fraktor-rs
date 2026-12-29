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

use super::MessageMismatch;

#[test]
fn any_of_needs_at_least_one_equal_value() {
  assert!(!MessageMismatch::any_of(&3, &[], &i32::eq));
  assert!(!MessageMismatch::any_of(&3, &[1, 2], &i32::eq));
  assert!(MessageMismatch::any_of(&3, &[1, 2, 3], &i32::eq));
}

#[test]
fn all_of_allows_one_witness_for_multiple_equal_values() {
  assert!(MessageMismatch::all_of::<i32, i32>(&[], &[], &i32::eq).is_none());
  assert!(MessageMismatch::all_of(&[1, 1, 2], &[2, 2, 1], &i32::eq).is_none());
}

#[test]
fn differences_keep_the_indices_of_every_unmatched_value() {
  let diff = MessageMismatch::all_of(&[2, 1, 2], &[1, 3, 3, 4], &i32::eq).unwrap();
  assert_eq!(diff.missing, [0, 2]);
  assert_eq!(diff.unexpected, [1, 2, 3]);
  assert_eq!(MessageMismatch::all_of::<i32, i32>(&[1], &[], &i32::eq).unwrap().missing, [0]);
  assert_eq!(MessageMismatch::all_of::<i32, i32>(&[], &[1], &i32::eq).unwrap().unexpected, [0]);
}
