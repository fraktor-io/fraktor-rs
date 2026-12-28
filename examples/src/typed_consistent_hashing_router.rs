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

//! A typed cache whose entries live in the routee chosen by the key's consistent hash.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala` (`#cache-actor`,
//! `#consistent-hashing-router`).

mod cache_command;
mod cached;

use std::{collections::HashMap, num::NonZeroU32};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  routing::Routers,
};

pub use cache_command::CacheCommand;
pub use cached::Cached;

/// Points on the hash ring for each routee, the default of Pekko's classic pool.
const VIRTUAL_NODES_FACTOR: NonZeroU32 = NonZeroU32::new(10).unwrap();

/// Returns an empty cache routee.
#[must_use]
pub fn cache() -> Behavior<CacheCommand> {
  holding(HashMap::new())
}

fn holding(entries: HashMap<String, String>) -> Behavior<CacheCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | CacheCommand::Entry { key, value } => {
      let mut next = entries.clone();
      next.insert(key, value);
      holding(next)
    },
    | CacheCommand::Get { key, reply_to } => {
      let routee = ctx.self_ref().path().name().to_owned();
      reply_to.tell(Cached { value: entries.get(&key).cloned(), routee });
      Behaviors::same()
    },
    | CacheCommand::Evict { key } => {
      let mut next = entries.clone();
      next.remove(&key);
      holding(next)
    },
  })
}

/// Returns a pool of `pool_size` caches that routes every command by [`CacheCommand::hash_key`].
///
/// # Panics
///
/// Panics when `pool_size` is `0`.
#[must_use]
pub fn cache_pool(pool_size: usize) -> Behavior<CacheCommand> {
  Routers::pool(pool_size, cache()).with_consistent_hashing_routing(VIRTUAL_NODES_FACTOR, CacheCommand::hash_key).into()
}
