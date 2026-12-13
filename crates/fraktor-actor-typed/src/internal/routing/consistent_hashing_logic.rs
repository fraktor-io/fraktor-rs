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

//! The consistent hashing routing logic of typed routers.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  sync::Arc,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::routing::ConsistentHash;
use fraktor_actor_kernel_domain::actor::Address;

use crate::{actor_ref::ActorRef, internal::routing::RoutingLogic};

/// Selects the routee that owns the hash key of the message on a consistent
/// hashing ring.
///
/// Mirrors `RoutingLogics.ConsistentHashingLogic`
/// (`RoutingLogic.scala:101-122`). The ring is the classic
/// [`ConsistentHash`] of the full address of each routee's path, so that
/// routees of a local system and of remote ones share one ring.
pub struct ConsistentHashingLogic<T> {
  mapping: Arc<dyn Fn(&T) -> String + Send + Sync>,
  base_address: Address,
  path_to_refs: BTreeMap<String, ActorRef<T>>,
  consistent_hash: ConsistentHash<String>,
}

impl<T> ConsistentHashingLogic<T> {
  /// Creates the logic with no routees, `virtual_nodes_factor` points on the
  /// ring for each routee, and `mapping` as the hash key of a message.
  /// Local routees are placed by their path with `base_address`.
  ///
  /// # Panics
  ///
  /// Panics when `virtual_nodes_factor` is `0`, as Pekko's `require`
  /// throws `IllegalArgumentException`.
  #[must_use]
  pub fn new(
    virtual_nodes_factor: u32,
    mapping: Arc<dyn Fn(&T) -> String + Send + Sync>,
    base_address: Address,
  ) -> Self {
    assert!(virtual_nodes_factor > 0, "requirement failed: virtualNodesFactor has to be a positive integer");
    Self {
      mapping,
      base_address,
      path_to_refs: BTreeMap::new(),
      consistent_hash: ConsistentHash::new(Vec::new(), virtual_nodes_factor),
    }
  }

  fn to_full_address_string(&self, routee: &ActorRef<T>) -> String {
    let path = routee.path();
    let address = path.root().address();
    if address.host().is_none() && address.port().is_none() {
      path.to_string_with_address(&self.base_address)
    } else {
      path.to_string()
    }
  }
}

impl<T: Send> RoutingLogic<T> for ConsistentHashingLogic<T> {
  /// # Panics
  ///
  /// Panics when there are no routees, as Pekko's `ConsistentHash.nodeFor`
  /// throws `IllegalStateException`.
  fn select_routee(&mut self, message: &T) -> ActorRef<T> {
    let key = (self.mapping)(message);
    let Some(node) = self.consistent_hash.node_for_str(&key) else {
      panic!("Can't get node for [{key}] from an empty node ring");
    };
    self.path_to_refs[node].clone()
  }

  fn routees_updated(&mut self, new_routees: Vec<ActorRef<T>>) {
    let updated: BTreeMap<String, ActorRef<T>> =
      new_routees.into_iter().map(|routee| (self.to_full_address_string(&routee), routee)).collect();
    let consistent_hash = if self.path_to_refs.is_empty() {
      ConsistentHash::new(updated.keys().cloned(), self.consistent_hash.virtual_nodes_factor())
    } else {
      let mut consistent_hash = self.consistent_hash.clone();
      for removed in self.path_to_refs.keys().filter(|key| !updated.contains_key(*key)) {
        consistent_hash = consistent_hash.remove(removed);
      }
      for added in updated.keys().filter(|key| !self.path_to_refs.contains_key(*key)) {
        consistent_hash = consistent_hash.add(added.clone());
      }
      consistent_hash
    };
    self.consistent_hash = consistent_hash;
    self.path_to_refs = updated;
  }
}
