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

use super::HashRingUpdate;

#[test]
fn keeps_the_ring_of_equal_paths() {
  assert_eq!(HashRingUpdate::between::<&str>(&[], &[]), HashRingUpdate::Keep);
  assert_eq!(HashRingUpdate::between(&["a", "b"], &["a", "b"]), HashRingUpdate::Keep);
}

#[test]
fn rebuilds_when_the_first_paths_come_or_the_last_ones_leave() {
  assert_eq!(HashRingUpdate::between(&[], &["a"]), HashRingUpdate::Rebuild);
  assert_eq!(HashRingUpdate::between(&["a"], &[]), HashRingUpdate::Rebuild);
}

#[test]
fn rebuilds_when_a_path_comes_leaves_or_takes_the_place_of_another() {
  assert_eq!(HashRingUpdate::between(&["a", "b"], &["a", "b", "c"]), HashRingUpdate::Rebuild);
  assert_eq!(HashRingUpdate::between(&["a", "b", "c"], &["b", "c"]), HashRingUpdate::Rebuild);
  assert_eq!(HashRingUpdate::between(&["a", "b"], &["a", "c"]), HashRingUpdate::Rebuild);
}
