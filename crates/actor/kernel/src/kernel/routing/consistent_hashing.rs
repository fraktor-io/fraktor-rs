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

//! Consistent-hashing router: the routing logic, the hash key and its
//! sources (mapping, hashable messages, envelopes), and the ring entry that
//! wraps each routee.
//!
//! Mirrors the types of `org.apache.pekko.routing.ConsistentHashing.scala`.

mod consistent_hash_key;
mod consistent_hash_mapping;
mod consistent_hashable;
mod consistent_hashable_envelope;
mod consistent_hashing_routing_logic;
mod routee;
mod self_address;

pub use consistent_hash_key::ConsistentHashKey;
pub use consistent_hash_mapping::ConsistentHashMapping;
pub use consistent_hashable::ConsistentHashable;
pub use consistent_hashable_envelope::ConsistentHashableEnvelope;
pub use consistent_hashing_routing_logic::ConsistentHashingRoutingLogic;
pub use routee::ConsistentRoutee;
