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

use super::{seen::Seen, AddressedNode};
use crate::join_map::JoinMap;

/// A pruning that its owner has started (`PruningState.scala:28-34`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PruningInitialized<N: AddressedNode> {
  owner: N,
  seen: JoinMap<N::Address, Seen>,
}

impl<N: AddressedNode> PruningInitialized<N> {
  /// A pruning that nobody but its owner has seen.
  pub const fn new(owner: N) -> Self {
    Self { owner, seen: JoinMap::new() }
  }

  /// The node that prunes.
  pub const fn owner(&self) -> &N {
    &self.owner
  }

  /// The addresses of the nodes that have seen it, in their order. The owner is not among them.
  pub fn seen(&self) -> impl Iterator<Item = &N::Address> {
    self.seen.iter().map(|(address, _)| address)
  }

  /// Whether the node with this address has seen it. The owner does not count.
  pub fn is_seen_by(&self, address: &N::Address) -> bool {
    self.seen.get(address).is_some()
  }

  /// Notes that the node with this address has seen it, and answers whether `self` changed. The owner
  /// is not noted (`PruningState.scala:29-32`).
  pub fn add_seen(&mut self, address: N::Address) -> bool {
    if matches!(self.owner.address().cmp(&address), Ordering::Equal) {
      return false;
    }
    self.seen.put(address, Seen).is_none()
  }
}

impl<N: AddressedNode + Ord> PruningInitialized<N> {
  /// Joins who has seen two states of one owner. Of two owners the one with the lower address stays, and
  /// `self` stays if the addresses are the same (`PruningState.scala:53-59`).
  pub(super) fn merge(&mut self, that: Self) -> bool {
    if matches!(self.owner.cmp(&that.owner), Ordering::Equal) {
      return self.seen.merge(&that.seen);
    }
    let that_wins = matches!(self.owner.address().cmp(that.owner.address()), Ordering::Greater);
    if that_wins {
      *self = that;
    }
    that_wins
  }
}
