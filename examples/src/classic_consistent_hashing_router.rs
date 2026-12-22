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

//! A cache whose entries live in the routee chosen by the key's consistent hash.

mod cache;
mod entry;
mod evict;
mod get;

use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::ConsistentHashKey;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::ConsistentHashMapping;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;

pub use cache::Cache;
pub use entry::Entry;
pub use evict::Evict;
pub use get::Get;

/// Maps `Evict` to its key, since `Evict` carries no hash key of its own.
#[must_use]
pub fn cache_hash_mapping() -> ConsistentHashMapping {
  ConsistentHashMapping::new(|message| {
    message.downcast_ref::<Evict>().map(|evict| ConsistentHashKey::from(evict.key.as_str()))
  })
}

/// Props for a consistent hashing pool of `nr_of_instances` caches.
///
/// The virtual nodes factor `0` takes the default of 10, as `ConsistentHashingPool(n)` does.
#[must_use]
pub fn cache_pool_props(nr_of_instances: usize) -> Props {
  Props::new(Cache::default).with_router(
    RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, nr_of_instances)
      .with_hash_mapping(cache_hash_mapping()),
  )
}
