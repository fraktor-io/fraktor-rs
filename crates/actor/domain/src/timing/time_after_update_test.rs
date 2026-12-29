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

use super::time_after_update;

#[test]
fn the_later_time_wins() {
  let cases =
    [(5, 9, 9), (9, 5, 9), (7, 7, 7), (i64::MAX, i64::MIN, i64::MIN), (i64::MIN, i64::MAX, i64::MIN), (-1, 1, 1)];
  for (current, now, expected) in cases {
    assert_eq!(time_after_update(current, now), expected, "{current} and {now}");
  }
}
