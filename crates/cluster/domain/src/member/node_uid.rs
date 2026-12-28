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

/// The number that tells two incarnations of a node with the same address apart
/// (`Member.scala:329-335`).
///
/// It is ordered as a signed 64-bit integer, although remoting carries it as an unsigned one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeUid(i64);

impl NodeUid {
  /// Creates a uid from the 64 bits that remoting carries.
  pub const fn new(bits: u64) -> Self {
    Self(bits as i64)
  }

  /// The 64 bits that remoting carries.
  pub const fn bits(self) -> u64 {
    self.0 as u64
  }

  /// The order of two nodes whose addresses compare as `address`: the uid counts only when the addresses
  /// are the same (`Member.scala:352-356`).
  pub const fn compare_nodes(address: Ordering, this: Self, other: Self) -> Ordering {
    match address {
      | Ordering::Equal => {
        if this.0 < other.0 {
          Ordering::Less
        } else if this.0 == other.0 {
          Ordering::Equal
        } else {
          Ordering::Greater
        }
      },
      | decided => decided,
    }
  }
}
