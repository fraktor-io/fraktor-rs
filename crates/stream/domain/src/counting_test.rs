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

//! Unit tests of the count of `take` and `drop`.

use super::ElementsLeft;

/// The answers of `count_one` for three elements, and whether something is left behind each of them.
fn counted(count: i64) -> [(bool, bool); 3] {
  let mut left = ElementsLeft::new(count);
  [(); 3].map(|()| (left.count_one(), left.is_empty()))
}

#[test]
fn a_positive_count_is_used_up_one_by_one() {
  assert!(!ElementsLeft::new(2).is_empty());
  assert_eq!(counted(2), [(true, false), (true, true), (false, true)]);
}

#[test]
fn zero_and_negative_counts_leave_nothing() {
  for count in [0, -1, i64::MIN] {
    assert!(ElementsLeft::new(count).is_empty());
    assert_eq!(counted(count), [(false, true); 3], "count {count}");
  }
}
