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

use super::tasks_to_file;

#[test]
fn the_tasks_scheduled_after_the_count_was_noted_are_left() {
  assert_eq!(tasks_to_file(5, 5, 3), 3);
  assert_eq!(tasks_to_file(5, 4, 3), 2);
  assert_eq!(tasks_to_file(5, 2, 3), 0);
  assert_eq!(tasks_to_file(5, 0, 3), 0);
}

#[test]
fn the_counts_wrap_around() {
  assert_eq!(tasks_to_file(1, u64::MAX, 3), 1);
}
