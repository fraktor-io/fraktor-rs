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

//! Routing logic that selects a routee by consistent hashing of a message key.

use alloc::{borrow::Cow, vec::Vec};
use core::num::NonZeroU32;

use fraktor_actor_domain::{actor::Address, routing::ConsistentHashRing};
use fraktor_actor_port::sync::LockFactory;

use super::{
  self_address::SelfAddress, ConsistentHashKey, ConsistentHashMapping, ConsistentHashableEnvelope, ConsistentRoutee,
};
use crate::kernel::actor::actor_ref_provider::ActorRefProvider;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{ConsistentHash, Routee, RoutingLogic};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

/// A ring, with the address and the routees that it was built for.
struct RingCache {
  self_address: Address,
  routees: Vec<Routee>,
  ring: ConsistentHash<ConsistentRoutee>,
}

/// Uses consistent hashing to select a routee based on the incoming message.
///
/// Mirrors `org.apache.pekko.routing.ConsistentHashingRoutingLogic`
/// (`routing/ConsistentHashing.scala:161-260`). The hash key is resolved in
/// Pekko's precedence order:
///
/// 1. `hash_mapping` (if defined for the message)
/// 2. [`ConsistentHashableEnvelope`]
/// 3. [`ConsistentHashable`](super::ConsistentHashable) attached via
///    [`Message::from_hashable`]
///
/// Messages without a key yield [`SelectedRoutee::None`].
pub struct ConsistentHashingRoutingLogic {
  self_address: SelfAddress,
  virtual_nodes_factor: NonZeroU32,
  hash_mapping: ConsistentHashMapping,
  cache: LockCell<Option<Arc<RingCache>>>,
}

impl ConsistentHashingRoutingLogic {
  const DEFAULT_VIRTUAL_NODES_FACTOR: NonZeroU32 = {
    let default = NonZeroU32::new(ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR);
    default.expect("the default virtual nodes factor is positive")
  };

  /// Creates a `ConsistentHashingRoutingLogic` for the system that others reach
  /// at `self_address`, with `virtual_nodes_factor` (`0` resolves to [`ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR`])
  /// and `hash_mapping`.
  #[must_use]
  pub fn new(self_address: Address, virtual_nodes_factor: u32, hash_mapping: ConsistentHashMapping) -> Self {
    Self::with_self_address(SelfAddress::Known(self_address), virtual_nodes_factor, hash_mapping)
  }

  /// Creates the logic of a router in the system of `provider`, which gives the
  /// address when the first ring is built (`ConsistentHashing.scala:173-179`).
  pub(crate) fn of_provider(
    provider: Weak<dyn ActorRefProvider>,
    virtual_nodes_factor: u32,
    hash_mapping: ConsistentHashMapping,
  ) -> Self {
    Self::with_self_address(SelfAddress::OfProvider(provider), virtual_nodes_factor, hash_mapping)
  }

  fn with_self_address(
    self_address: SelfAddress,
    virtual_nodes_factor: u32,
    hash_mapping: ConsistentHashMapping,
  ) -> Self {
    let ring = ConsistentHashRing::new(ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR);
    let effective = NonZeroU32::new(ring.effective_virtual_nodes_factor(virtual_nodes_factor));
    Self {
      self_address,
      virtual_nodes_factor: effective.unwrap_or(Self::DEFAULT_VIRTUAL_NODES_FACTOR),
      hash_mapping,
      cache: LockCell::new(SpinLockFactory.new_lock(), "ConsistentHashingRoutingLogic::cache", None),
    }
  }

  /// Returns the effective virtual-nodes factor used for the hash ring.
  #[must_use]
  pub const fn virtual_nodes_factor(&self) -> u32 {
    self.virtual_nodes_factor.get()
  }

  /// Returns a copy with `virtual_nodes_factor`.
  #[must_use]
  pub fn with_virtual_nodes_factor(&self, virtual_nodes_factor: u32) -> Self {
    Self::with_self_address(self.self_address.clone(), virtual_nodes_factor, self.hash_mapping.clone())
  }

  /// Returns a copy with `hash_mapping`.
  #[must_use]
  pub fn with_hash_mapping(&self, hash_mapping: ConsistentHashMapping) -> Self {
    Self::with_self_address(self.self_address.clone(), self.virtual_nodes_factor.get(), hash_mapping)
  }

  fn extract_key<'m>(&self, message: &'m Message) -> Option<Cow<'m, ConsistentHashKey>> {
    if let Some(key) = self.hash_mapping.map(message) {
      return Some(Cow::Owned(key));
    }
    if let Some(envelope) = message.downcast_ref::<ConsistentHashableEnvelope>() {
      return Some(Cow::Borrowed(envelope.hash_key()));
    }
    message.consistent_hash_key().map(Cow::Owned)
  }

  /// Returns the ring of `routees`, or `None` when the system is gone.
  ///
  /// Pekko routes no message until the transport has an address, and tries again with the next one
  /// (`ConsistentHashing.scala:173-184`). Here the provider gives its local address until then, so the ring is
  /// built again when the address is another one.
  fn ring_for(&self, routees: &[Routee]) -> Option<Arc<RingCache>> {
    let current = self.cache.with(|slot| slot.clone());
    if let Some(cached) = current {
      let same_address = self.self_address.with(|address| *address == cached.self_address)?;
      if same_address && cached.routees.as_slice() == routees {
        return Some(cached);
      }
    }
    let self_address = self.self_address.with(Address::clone)?;
    let entries = routees.iter().map(|routee| ConsistentRoutee::new(routee.clone(), self_address.clone()));
    let ring = ConsistentHash::new(entries, self.virtual_nodes_factor);
    let fresh = Arc::new(RingCache { self_address, routees: routees.to_vec(), ring });
    let replaced = self.cache.with(|slot| slot.replace(Arc::clone(&fresh)));
    drop(replaced);
    Some(fresh)
  }
}

impl RoutingLogic for ConsistentHashingRoutingLogic {
  fn select<'a>(&self, message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      return SelectedRoutee::None;
    }
    let Some(key) = self.extract_key(message) else {
      return SelectedRoutee::None;
    };
    let Some(cached) = self.ring_for(routees) else {
      return SelectedRoutee::None;
    };
    if cached.ring.is_empty() {
      return SelectedRoutee::None;
    }
    cached.ring.node_for_key(&key).map_or(SelectedRoutee::None, |entry| SelectedRoutee::Owned(entry.routee().clone()))
  }
}
