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

//! Typed consistent hashing pool: a cache split over routees by key.
//!
//! Teaches:
//! - Building a consistent hashing pool with `Routers::pool` and
//!   `PoolRouter::with_consistent_hashing_routing`
//! - Naming the hash key of every command in one function (`CacheCommand::hash_key`), where the
//!   classic pool takes it from `ConsistentHashable`, a `ConsistentHashMapping`, or a
//!   `ConsistentHashableEnvelope`
//! - Commands with the same key reach the same routee, so a `Get` finds the routee's `Entry`
//! - Answering to an explicit `reply_to` instead of the classic `sender()`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala` (`#cache-actor`,
//!   `#consistent-hashing-router`)
//! - `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala`
//!   (`#consistent-hashing`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_consistent_hashing_router`

use std::{
  collections::BTreeSet,
  io::{self, Write},
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  run_example,
  typed_consistent_hashing_router::{cache_pool, CacheCommand, Cached},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const POOL_SIZE: usize = 10;
/// Not a multiple of `POOL_SIZE`, so that round-robin routing could not send a key to the same routee
/// in every pass over the keys.
const KEYS: usize = 37;

fn put(cache: &ActorRef<CacheCommand>, key: &str, value: &str) {
  cache.tell(CacheCommand::Entry { key: key.to_owned(), value: value.to_owned() });
}

fn get(cache: &ActorRef<CacheCommand>, probe: &TestProbe<Cached>, key: &str) -> Cached {
  cache.tell(CacheCommand::Get { key: key.to_owned(), reply_to: probe.actor_ref().clone() });
  probe.receive_message()
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-consistent-hashing-router", setup);
  let cache = kit.spawn_named(cache_pool(POOL_SIZE), "cache");
  let probe = kit.create_test_probe::<Cached>();

  put(&cache, "hello", "HELLO");
  put(&cache, "hi", "HI");
  writeln!(out, "get hello: {:?}", get(&cache, &probe, "hello").value)?;
  writeln!(out, "get hi: {:?}", get(&cache, &probe, "hi").value)?;

  cache.tell(CacheCommand::Evict { key: String::from("hi") });
  writeln!(out, "get hi after evict: {:?}", get(&cache, &probe, "hi").value)?;
  writeln!(out, "get hello after evict: {:?}", get(&cache, &probe, "hello").value)?;

  let keys: Vec<String> = (0..KEYS).map(|index| format!("key-{index}")).collect();
  for key in &keys {
    put(&cache, key, &key.to_uppercase());
  }
  let first: Vec<Cached> = keys.iter().map(|key| get(&cache, &probe, key)).collect();
  let second: Vec<Cached> = keys.iter().map(|key| get(&cache, &probe, key)).collect();
  let found = first.iter().filter(|cached| cached.value.is_some()).count();
  let routees: BTreeSet<&str> = first.iter().map(|cached| cached.routee.as_str()).collect();
  writeln!(out, "found {found} of {KEYS} keys")?;
  writeln!(out, "each key stays on its routee: {}", first == second)?;
  writeln!(out, "keys are split over several routees: {}", routees.len() > 1)?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
