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

use fraktor_distributed_data_kernel_domain::majority_size;

#[test]
fn respect_majority_min_cap() {
  let min_cap = 5;
  let expected = [(3, 3), (4, 4), (5, 5), (6, 5), (7, 5), (8, 5), (9, 5), (10, 6), (11, 6), (12, 7)];
  for (nodes, size) in expected {
    assert_eq!(majority_size(nodes, min_cap, 0), size, "{nodes} nodes");
  }
}

#[test]
fn calculate_majority_with_additional() {
  let expected = [
    (3, 1, 3),
    (3, 2, 3),
    (4, 1, 4),
    (5, 1, 4),
    (5, 2, 5),
    (6, 1, 5),
    (7, 1, 5),
    (8, 1, 6),
    (8, 2, 7),
    (9, 1, 6),
    (10, 1, 7),
    (11, 1, 7),
    (11, 3, 9),
  ];
  for (nodes, additional, size) in expected {
    assert_eq!(majority_size(nodes, 0, additional), size, "{nodes} nodes and {additional} additional");
  }
}

#[test]
fn calculate_majority_with_additional_and_min_cap() {
  assert_eq!(majority_size(9, 5, 1), 6);
  assert_eq!(majority_size(9, 7, 1), 7);
  assert_eq!(majority_size(9, 10, 1), 9);
}

/// `Replicator.scala:2622-2625` adds 32-bit numbers.
#[test]
fn the_whole_domain_of_the_arguments_has_an_answer() {
  assert_eq!(majority_size(0, 0, 0), 0);
  assert_eq!(majority_size(0, i32::MAX, i32::MAX), 0);
  assert_eq!(majority_size(1, 0, 0), 1);
  assert_eq!(majority_size(2, 0, 0), 2);
  assert_eq!(majority_size(3, 0, i32::MAX - 2), 3);
  assert_eq!(majority_size(3, 0, i32::MAX - 1), 0, "the sum wraps, and only the cap counts");
  assert_eq!(majority_size(3, 2, i32::MAX), 2);
  assert_eq!(majority_size(9, 0, -2), 3);
  assert_eq!(majority_size(9, -5, -7), -2);
  assert_eq!(majority_size(-3, 0, 0), -3);
  assert_eq!(majority_size(i32::MAX, 0, 0), 1 << 30);
  assert_eq!(majority_size(i32::MIN, i32::MIN, i32::MIN), i32::MIN);
}
