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

use super::MaxIncrement;

#[test]
fn an_increment_leaves_a_margin_before_the_next_update() {
  let cases = [(i64::MIN, 0), (0, 0), (99_999, 0), (100_000, 0), (100_001, 1), (i64::MAX, i64::MAX - 100_000)];
  for (interval, expected) in cases {
    assert_eq!(MaxIncrement::between_updates(interval), MaxIncrement(expected), "{interval}");
  }
}

#[test]
fn an_increment_is_reached_by_the_difference_of_the_times() {
  let three = MaxIncrement(3);
  let cases =
    [(2, 0, false), (3, 0, true), (4, 0, true), (i64::MIN + 1, i64::MAX, false), (i64::MIN + 2, i64::MAX, true)];
  for (time, updated_time, expected) in cases {
    assert_eq!(three.is_reached(time, updated_time), expected, "{time} after {updated_time}");
  }
  assert!(MaxIncrement(0).is_reached(7, 7));
}
