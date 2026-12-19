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
use core::fmt::Display;

use fraktor_actor_kernel_domain::routing::ConsistentHashRing;

use crate::kernel::routing::consistent_hashing::ConsistentHashKey;
use crate::kernel::routing::MurmurHash;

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
  nodes: BTreeMap<i32, T>,
  collisions: BTreeMap<i32, Vec<T>>,
  virtual_nodes_factor: u32,
  node_hash_ring: Vec<i32>,
  node_ring: Vec<T>,
}

impl<T: Clone + Display> ConsistentHash<T> {
  /// Builds a ring from `nodes` with `virtual_nodes_factor` virtual nodes per
  /// node.
  ///
  /// # Panics
  ///
  /// Panics when `virtual_nodes_factor < 1`, matching Pekko's
  /// `IllegalArgumentException("virtualNodesFactor must be >= 1")`.
  #[must_use]
  pub fn new(nodes: impl IntoIterator<Item = T>, virtual_nodes_factor: u32) -> Self {
    assert!(ConsistentHashRing::is_valid_virtual_nodes_factor(virtual_nodes_factor), "virtualNodesFactor must be >= 1");
    let mut ring_nodes = BTreeMap::new();
    let mut collisions = BTreeMap::new();
    for node in nodes {
      Self::claim(&mut ring_nodes, &mut collisions, node, virtual_nodes_factor);
    }
    Self::from_parts(ring_nodes, collisions, virtual_nodes_factor)
  }

  /// Returns the virtual-nodes factor of this ring.
  #[must_use]
  pub const fn virtual_nodes_factor(&self) -> u32 {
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
    for vnode in 1..=self.virtual_nodes_factor {
      let hash = MurmurHash::concatenate_node_hash(node_hash, vnode as i32);
      let remaining: Vec<T> = Self::claimants(&nodes, &collisions, hash)
        .into_iter()
        .filter(|candidate| candidate.to_string() != node_key)
        .collect();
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

  fn from_parts(nodes: BTreeMap<i32, T>, collisions: BTreeMap<i32, Vec<T>>, virtual_nodes_factor: u32) -> Self {
    let mut node_hash_ring = Vec::with_capacity(nodes.len());
    let mut node_ring = Vec::with_capacity(nodes.len());
    for (&hash, node) in &nodes {
      node_hash_ring.push(hash);
      node_ring.push(node.clone());
    }
    Self { nodes, collisions, virtual_nodes_factor, node_hash_ring, node_ring }
  }

  fn claimants(nodes: &BTreeMap<i32, T>, collisions: &BTreeMap<i32, Vec<T>>, hash: i32) -> Vec<T> {
    let Some(owner) = nodes.get(&hash) else {
      return Vec::new();
    };
    let mut list = Vec::new();
    list.push(owner.clone());
    if let Some(others) = collisions.get(&hash) {
      list.extend(others.iter().cloned());
    }
    list
  }

  fn set_claimants(nodes: &mut BTreeMap<i32, T>, collisions: &mut BTreeMap<i32, Vec<T>>, hash: i32, claimants: Vec<T>) {
    if claimants.is_empty() {
      nodes.remove(&hash);
      collisions.remove(&hash);
      return;
    }
    let mut keyed: Vec<(String, T)> = claimants.into_iter().map(|node| (node.to_string(), node)).collect();
    keyed.sort_by(|left, right| left.0.cmp(&right.0));
    let mut iter = keyed.into_iter().map(|(_, node)| node);
    if let Some(owner) = iter.next() {
      nodes.insert(hash, owner);
      let others: Vec<T> = iter.collect();
      if others.is_empty() {
        collisions.remove(&hash);
      } else {
        collisions.insert(hash, others);
      }
    }
  }

  fn claim(nodes: &mut BTreeMap<i32, T>, collisions: &mut BTreeMap<i32, Vec<T>>, node: T, virtual_nodes_factor: u32) {
    let node_key = node.to_string();
    let node_hash = MurmurHash::string_hash(&node_key);
    for vnode in 1..=virtual_nodes_factor {
      let hash = MurmurHash::concatenate_node_hash(node_hash, vnode as i32);
      let mut others: Vec<T> = Self::claimants(nodes, collisions, hash)
        .into_iter()
        .filter(|candidate| candidate.to_string() != node_key)
        .collect();
      others.push(node.clone());
      Self::set_claimants(nodes, collisions, hash, others);
    }
  }
}
