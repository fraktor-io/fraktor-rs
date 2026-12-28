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

use core::cmp::Ordering;

/// Identifies one incarnation of a node by its address and its uid (`Member.scala:324-358`).
///
/// The order of the keys compares the address first, as [`compare_address`](Self::compare_address) does,
/// and then the uid as a signed number. [`NodeUid::compare_nodes`](super::NodeUid::compare_nodes) does the
/// second step. The first member in this order becomes the leader, so every node of a cluster has to agree
/// on it.
pub trait NodeKey: Ord + Clone {
  /// Compares only the addresses: the host by its UTF-16 code units, then the port. Protocol and system are
  /// the same in one cluster and do not count (`Member.scala:132-138`).
  fn compare_address(&self, other: &Self) -> Ordering;
}
