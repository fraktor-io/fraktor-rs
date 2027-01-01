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

//! Immutable consistent-hashing node ring matching `org.apache.pekko.routing.ConsistentHash`.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::{fmt::Display, num::NonZeroU32};

use fraktor_actor_domain::routing::ConsistentHashRing;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::routing::consistent_hashing::ConsistentHashKey;
use crate::kernel::routing::MurmurHash;
use crate::kernel::UserValue;

/// The owner of each place in the ring.
type Owners<T> = DropOneByOne<BTreeMap<i32, T>>;

/// The nodes that wait behind the owner of a place, in their order.
type Collisions<T> = DropOneByOne<BTreeMap<i32, DropOneByOne<Vec<T>>>>;

/// Consistent-hashing node ring with virtual nodes and order-independent
/// collision resolution.
///
/// Mirrors `org.apache.pekko.routing.ConsistentHash` (`routing/ConsistentHash.scala`).
/// Nodes are identified by their `Display` (`toString`) representation. When
/// virtual nodes of different nodes hash to the same ring position, the node
/// with the lexicographically smallest `to_string()` owns that position, and
/// other claimants are retained so they take over if the owner is removed.
#[derive(Clone, Debug)]
pub struct ConsistentHash<T> {
  nodes: Owners<T>,
  collisions: Collisions<T>,
  virtual_nodes_factor: NonZeroU32,
  node_hash_ring: Vec<i32>,
  node_ring: DropOneByOne<Vec<T>>,
}

impl<T: Clone + Display> ConsistentHash<T> {
  /// Builds a ring from `nodes` with `virtual_nodes_factor` virtual nodes per
  /// node.
  ///
  /// The type of the factor stands for Pekko's check that
  /// `virtualNodesFactor must be >= 1` (`ConsistentHash.scala:43`, `:135`).
  #[must_use]
  pub fn new(nodes: impl IntoIterator<Item = T>, virtual_nodes_factor: NonZeroU32) -> Self {
    let mut ring_nodes = DropOneByOne::default();
    let mut collisions = DropOneByOne::default();
    for node in nodes {
      Self::claim(&mut ring_nodes, &mut collisions, node, virtual_nodes_factor);
    }
    Self::from_parts(ring_nodes, collisions, virtual_nodes_factor)
  }

  /// Returns the virtual-nodes factor of this ring.
  #[must_use]
  pub const fn virtual_nodes_factor(&self) -> NonZeroU32 {
    self.virtual_nodes_factor
  }

  /// Returns `true` when no nodes are in the ring.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.nodes.is_empty()
  }

  /// Returns a new ring with `node` added.
  ///
  /// Mirrors `ConsistentHash.:+` / `ConsistentHash.add`.
  #[must_use]
  pub fn add(&self, node: T) -> Self {
    let mut nodes = self.nodes.clone();
    let mut collisions = self.collisions.clone();
    Self::claim(&mut nodes, &mut collisions, node, self.virtual_nodes_factor);
    Self::from_parts(nodes, collisions, self.virtual_nodes_factor)
  }

  /// Returns a new ring with `node` removed.
  ///
  /// Mirrors `ConsistentHash.:-` / `ConsistentHash.remove`.
  #[must_use]
  pub fn remove(&self, node: &T) -> Self {
    let mut nodes = self.nodes.clone();
    let mut collisions = self.collisions.clone();
    let node_key = node.to_string();
    let node_hash = MurmurHash::string_hash(&node_key);
    for vnode in 1..=self.virtual_nodes_factor.get() {
      let hash = MurmurHash::concatenate_node_hash(node_hash, vnode as i32);
      let remaining = Self::other_claimants(&nodes, &collisions, hash, &node_key);
      Self::set_claimants(&mut nodes, &mut collisions, hash, remaining);
    }
    Self::from_parts(nodes, collisions, self.virtual_nodes_factor)
  }

  /// Returns the node responsible for `key`, or `None` if the ring is empty.
  ///
  /// Mirrors `ConsistentHash.nodeFor(Array[Byte])`.
  #[must_use]
  pub fn node_for_bytes(&self, key: &[u8]) -> Option<&T> {
    self.node_for_hash(MurmurHash::array_hash(key))
  }

  /// Returns the node responsible for `key`, or `None` if the ring is empty.
  ///
  /// Mirrors `ConsistentHash.nodeFor(String)`.
  #[must_use]
  pub fn node_for_str(&self, key: &str) -> Option<&T> {
    self.node_for_hash(MurmurHash::string_hash(key))
  }

  /// Returns the node responsible for `key`, or `None` if the ring is empty.
  #[must_use]
  pub fn node_for_key(&self, key: &ConsistentHashKey) -> Option<&T> {
    self.node_for_hash(key.hash_value())
  }

  fn node_for_hash(&self, hash: i32) -> Option<&T> {
    let search_pos = match self.node_hash_ring.binary_search(&hash) {
      | Ok(pos) | Err(pos) => pos,
    };
    let index = ConsistentHashRing::clockwise_index(self.node_hash_ring.len(), search_pos)?;
    self.node_ring.get(index)
  }

  fn from_parts(nodes: Owners<T>, collisions: Collisions<T>, virtual_nodes_factor: NonZeroU32) -> Self {
    let mut node_hash_ring = Vec::with_capacity(nodes.len());
    let mut node_ring = DropOneByOne(Vec::with_capacity(nodes.len()));
    for (&hash, node) in nodes.iter() {
      node_hash_ring.push(hash);
      node_ring.push(node.clone());
    }
    Self { nodes, collisions, virtual_nodes_factor, node_hash_ring, node_ring }
  }

  /// Copies the nodes at `hash` except the one named `node_key`, the owner first.
  fn other_claimants(nodes: &Owners<T>, collisions: &Collisions<T>, hash: i32, node_key: &str) -> DropOneByOne<Vec<T>> {
    let mut others = DropOneByOne::<Vec<T>>::default();
    let waiting = collisions.get(&hash).into_iter().flat_map(|waiting| waiting.iter());
    for node in nodes.get(&hash).into_iter().chain(waiting) {
      if node.to_string() != node_key {
        others.push(node.clone());
      }
    }
    others
  }

  /// Gives the place at `hash` to `claimants`. What they replace goes one by one.
  fn set_claimants(nodes: &mut Owners<T>, collisions: &mut Collisions<T>, hash: i32, claimants: DropOneByOne<Vec<T>>) {
    let mut keyed = DropOneByOne(Vec::with_capacity(claimants.len()));
    for node in claimants {
      keyed.push((node.to_string(), node));
    }
    keyed.sort_by(|left: &(String, T), right| left.0.cmp(&right.0));
    let mut sorted = keyed.into_iter().map(|(_, node)| node);
    let owner = sorted.next();
    let mut waiting = DropOneByOne::<Vec<T>>::default();
    waiting.extend(sorted);
    drop(DropOneByOne(match owner {
      | Some(owner) => nodes.insert(hash, owner),
      | None => nodes.remove(&hash),
    }));
    if waiting.is_empty() {
      collisions.remove(&hash);
    } else {
      collisions.insert(hash, waiting);
    }
  }

  fn claim(nodes: &mut Owners<T>, collisions: &mut Collisions<T>, node: T, virtual_nodes_factor: NonZeroU32) {
    let node = UserValue::new(node);
    let node_key = node.to_string();
    let node_hash = MurmurHash::string_hash(&node_key);
    for vnode in 1..=virtual_nodes_factor.get() {
      let hash = MurmurHash::concatenate_node_hash(node_hash, vnode as i32);
      let mut claimants = Self::other_claimants(nodes, collisions, hash, &node_key);
      claimants.push(T::clone(&node));
      Self::set_claimants(nodes, collisions, hash, claimants);
    }
  }
}
