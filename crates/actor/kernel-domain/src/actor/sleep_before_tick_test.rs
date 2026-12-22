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

use super::sleep_before_tick;

#[test]
fn the_sleep_ends_at_the_next_tick_and_lasts_at_most_one() {
  assert_eq!(sleep_before_tick(-1, 10), 0);
  assert_eq!(sleep_before_tick(0, 10), 0);
  assert_eq!(sleep_before_tick(1, 10), 1);
  assert_eq!(sleep_before_tick(10, 10), 10);
  assert_eq!(sleep_before_tick(510, 10), 10);
}
