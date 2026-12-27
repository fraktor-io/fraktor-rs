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

//! How far the data of a removed node is pruned.

mod addressed_node;
mod pruning_initialized;
mod pruning_performed;
mod seen;

pub use addressed_node::AddressedNode;
pub use pruning_initialized::PruningInitialized;
pub use pruning_performed::PruningPerformed;

/// The pruning of one removed node (`PruningState.scala:24-65`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PruningState<N: AddressedNode> {
  /// The owner has started it, and waits until every node has seen that.
  Initialized(PruningInitialized<N>),
  /// It is finished. The marker keeps the data of the removed node from coming back.
  Performed(PruningPerformed),
}

impl<N: AddressedNode + Ord> PruningState<N> {
  /// Notes that the node with this address has seen the state, and answers whether `self` changed. A
  /// finished pruning notes nothing (`PruningState.scala:29-37`).
  pub fn add_seen(&mut self, address: N::Address) -> bool {
    match self {
      | Self::Initialized(initialized) => initialized.add_seen(address),
      | Self::Performed(_) => false,
    }
  }

  /// Keeps the state that is further along, and answers whether `self` changed. A finished pruning
  /// wins, and then the later obsolete time (`PruningState.scala:48-60`).
  pub fn merge(&mut self, that: Self) -> bool {
    match (&mut *self, that) {
      | (Self::Performed(mine), Self::Performed(theirs)) => mine.merge(theirs),
      | (Self::Performed(_), Self::Initialized(_)) => false,
      | (Self::Initialized(mine), Self::Initialized(theirs)) => mine.merge(theirs),
      | (Self::Initialized(_), that) => {
        *self = that;
        true
      },
    }
  }
}
