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

use super::ConsistentHashRing;

#[test]
fn zero_uses_the_system_virtual_node_factor() {
  let ring = ConsistentHashRing::new(7);
  assert_eq!(ring.default_virtual_nodes_factor(), 7);
  assert_eq!(ring.effective_virtual_nodes_factor(0), 7);
  assert_eq!(ring.effective_virtual_nodes_factor(1), 1);
  assert_eq!(ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR, 10);
}

#[test]
fn a_virtual_node_factor_must_be_positive() {
  assert!(!ConsistentHashRing::is_valid_virtual_nodes_factor(0));
  assert!(ConsistentHashRing::is_valid_virtual_nodes_factor(1));
  assert!(ConsistentHashRing::is_valid_virtual_nodes_factor(u32::MAX));
}

#[test]
fn an_empty_ring_has_no_owner() {
  assert_eq!(ConsistentHashRing::clockwise_index(0, 0), None);
}

#[test]
fn clockwise_lookup_wraps_past_the_end_of_the_ring() {
  assert_eq!(ConsistentHashRing::clockwise_index(4, 0), Some(0));
  assert_eq!(ConsistentHashRing::clockwise_index(4, 2), Some(2));
  assert_eq!(ConsistentHashRing::clockwise_index(4, 3), Some(3));
  assert_eq!(ConsistentHashRing::clockwise_index(4, 4), Some(0));
  assert_eq!(ConsistentHashRing::clockwise_index(4, usize::MAX), Some(0));
}
