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

use alloc::{
  borrow::Cow,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::num::NonZeroU32;

use fraktor_actor_domain::{actor::Address, routing::ConsistentHashRing};
use fraktor_actor_port::sync::LockFactory;

use super::{ConsistentHashKey, ConsistentHashMapping, ConsistentHashableEnvelope, ConsistentRoutee};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload};
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{ConsistentHash, Routee, RoutingLogic};
use crate::kernel::serialization::NullSerializer;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use crate::kernel::UserValue;

/// A ring, with the address and the routees that it was built for.
struct RingCache {
  self_address: Address,
  routees: DropOneByOne<Vec<Routee>>,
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
///
/// A key that is neither bytes nor a string is hashed over the bytes that the
/// [`SerializationExtension`](crate::kernel::serialization::SerializationExtension) of the system
/// writes for it. When that fails, the logic logs a warning and yields [`SelectedRoutee::None`]
/// (`ConsistentHashing.scala:226-242`).
pub struct ConsistentHashingRoutingLogic {
  /// The system that hosts the router. The reference is weak, because the system owns the router.
  system: Weak<SharedTables>,
  virtual_nodes_factor: NonZeroU32,
  hash_mapping: ConsistentHashMapping,
  cache: LockCell<Option<Arc<RingCache>>>,
}

impl ConsistentHashingRoutingLogic {
  const DEFAULT_VIRTUAL_NODES_FACTOR: NonZeroU32 = {
    let default = NonZeroU32::new(ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR);
    default.expect("the default virtual nodes factor is positive")
  };

  /// Creates a `ConsistentHashingRoutingLogic` for a router in `system`, with
  /// `virtual_nodes_factor` (`0` resolves to [`ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR`])
  /// and `hash_mapping`.
  ///
  /// The logic does not keep the system alive. Once the system is gone, it selects no routee.
  #[must_use]
  pub fn new(system: &ActorSystem, virtual_nodes_factor: u32, hash_mapping: ConsistentHashMapping) -> Self {
    let owner = system.dead_letters().dead_letters_owner().cloned().unwrap_or_default();
    Self::of_system(owner, virtual_nodes_factor, hash_mapping)
  }

  /// Creates the logic of a router in `system`, whose provider gives the address when the first
  /// ring is built (`ConsistentHashing.scala:173-183`).
  pub(crate) fn of_system(
    system: Weak<SharedTables>,
    virtual_nodes_factor: u32,
    hash_mapping: ConsistentHashMapping,
  ) -> Self {
    let ring = ConsistentHashRing::new(ConsistentHashRing::DEFAULT_VIRTUAL_NODES_FACTOR);
    let effective = NonZeroU32::new(ring.effective_virtual_nodes_factor(virtual_nodes_factor));
    Self {
      system,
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
    Self::of_system(self.system.clone(), virtual_nodes_factor, self.hash_mapping.clone())
  }

  /// Returns a copy with `hash_mapping`.
  #[must_use]
  pub fn with_hash_mapping(&self, hash_mapping: ConsistentHashMapping) -> Self {
    Self::of_system(self.system.clone(), self.virtual_nodes_factor.get(), hash_mapping)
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

  /// Returns the ring of `routees`, or `None` while the system has no address.
  ///
  /// No message is routed until the transport has an address, and the next message tries again
  /// (`ConsistentHashing.scala:173-183`). A ring is built again when the address is another one.
  fn ring_for(&self, system: &SharedTables, routees: &[Routee]) -> Option<Arc<RingCache>> {
    let self_address = system.provider().default_address()?;
    let current = self.cache.with(|slot| slot.clone());
    if let Some(cached) = current {
      if *self_address == cached.self_address && cached.routees.as_slice() == routees {
        return Some(cached);
      }
    }
    let entries = routees.iter().map(|routee| ConsistentRoutee::new(routee.clone(), self_address.clone()));
    let ring = ConsistentHash::new(entries, self.virtual_nodes_factor);
    let fresh =
      Arc::new(RingCache { self_address: self_address.clone(), routees: DropOneByOne(routees.to_vec()), ring });
    let replaced = self.cache.with(|slot| slot.replace(Arc::clone(&fresh)));
    drop(replaced);
    Some(fresh)
  }

  /// Returns the routee that owns `key`, or why there is none.
  fn target(&self, system: &SharedTables, routees: &[Routee], key: &ConsistentHashKey) -> Result<Routee, String> {
    let cached = self.ring_for(system, routees).ok_or_else(|| String::from("defaultAddress not available yet"))?;
    let node = match key {
      | ConsistentHashKey::Bytes(bytes) => cached.ring.node_for_bytes(bytes),
      | ConsistentHashKey::String(text) => cached.ring.node_for_str(text),
      | ConsistentHashKey::Object(value) => Self::node_for_object(system, &cached.ring, value)?,
    };
    Ok(node.map_or(Routee::NoRoutee, |entry| entry.routee().clone()))
  }

  /// Finds the node for the data in `value` by its type, as the match on `hashData` does
  /// (`ConsistentHashing.scala:231-237`).
  fn node_for_object<'r>(
    system: &SharedTables,
    ring: &'r ConsistentHash<ConsistentRoutee>,
    value: &Message,
  ) -> Result<Option<&'r ConsistentRoutee>, String> {
    if let Some(bytes) = value.downcast_ref::<Vec<u8>>() {
      return Ok(ring.node_for_bytes(bytes));
    }
    if let Some(text) = value.downcast_ref::<String>() {
      return Ok(ring.node_for_str(text));
    }
    if let Some(text) = value.downcast_ref::<&'static str>() {
      return Ok(ring.node_for_str(text));
    }
    if NullSerializer::is_null_message(value) {
      return Err(String::from("Unexpected hashdata: null"));
    }
    Self::wire_bytes(system, value).map(|bytes| ring.node_for_bytes(&bytes))
  }

  /// Returns the bytes that the serializer of `value` writes, or the message of its failure. A
  /// panic of the serializer is one too, as an exception is to `NonFatal`.
  fn wire_bytes(system: &SharedTables, value: &Message) -> Result<Vec<u8>, String> {
    let extension = system.serialization_extension().and_then(|found| found.ok_or_else(ExtensionError::not_registered));
    let serialization = extension.map_err(|error| error.to_string())?;
    match catch_unwind(|| serialization.serialize(value)) {
      | Ok(written) => written.map_err(|error| String::from(error.message())),
      | Err(payload) => {
        let payload = DropOneByOne(Some(payload));
        let described = payload.as_ref().map(|payload| describe_panic_payload(&**payload));
        Err(described.map_or_else(String::new, |(name, text)| text.unwrap_or_else(|| String::from(name))))
      },
    }
  }

  /// Returns the text of `key` in a log line.
  fn key_text(key: &ConsistentHashKey) -> String {
    match key {
      | ConsistentHashKey::Bytes(bytes) => format!("{bytes:?}"),
      | ConsistentHashKey::String(text) => text.clone(),
      | ConsistentHashKey::Object(value) if NullSerializer::is_null_message(value) => String::from("null"),
      | ConsistentHashKey::Object(value) => value.display_text(),
    }
  }
}

impl RoutingLogic for ConsistentHashingRoutingLogic {
  fn select<'a>(&self, message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      return SelectedRoutee::None;
    }
    let Some(key) = self.extract_key(message).map(UserValue::new) else {
      return SelectedRoutee::None;
    };
    let Some(system) = self.system.upgrade() else {
      return SelectedRoutee::None;
    };
    match self.target(&system, routees, &key) {
      | Ok(Routee::NoRoutee) => SelectedRoutee::None,
      | Ok(routee) => SelectedRoutee::Owned(routee),
      | Err(reason) => {
        system.log_of_part("ConsistentHashingRoutingLogic", LogLevel::Warning, || {
          let key = Self::key_text(&key);
          format!("Couldn't route message with consistent hash key [{key}] due to [{reason}]")
        });
        SelectedRoutee::None
      },
    }
  }
}
