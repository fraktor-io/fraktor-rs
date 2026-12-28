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

//! Checks that the typed consistent hashing cache sends each key's commands to one routee.

use std::collections::BTreeSet;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_consistent_hashing_router::{cache_pool, CacheCommand, Cached};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const POOL_SIZE: usize = 10;
/// Not a multiple of `POOL_SIZE`, so that round-robin routing could not send a key to the same routee
/// in every pass over the keys.
const KEYS: usize = 37;

struct CacheWorld {
  kit: ActorTestKit,
  cache: ActorRef<CacheCommand>,
  probe: TestProbe<Cached>,
}

impl CacheWorld {
  fn new(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let cache = kit.spawn_named(cache_pool(POOL_SIZE), "cache");
    let probe = kit.create_test_probe::<Cached>();
    Self { kit, cache, probe }
  }

  fn entry(&self, key: &str, value: &str) {
    self.cache.tell(CacheCommand::Entry { key: key.to_owned(), value: value.to_owned() });
  }

  fn evict(&self, key: &str) {
    self.cache.tell(CacheCommand::Evict { key: key.to_owned() });
  }

  fn get(&self, key: &str) -> Cached {
    self.cache.tell(CacheCommand::Get { key: key.to_owned(), reply_to: self.probe.actor_ref().clone() });
    self.probe.receive_message()
  }

  fn values(&self, keys: &[String]) -> Vec<Option<String>> {
    keys.iter().map(|key| self.get(key).value).collect()
  }
}

#[test]
fn get_finds_the_entry_and_evict_removes_it() {
  let mut world = CacheWorld::new("typed-consistent-hashing-doc");
  world.entry("hello", "HELLO");
  world.entry("hi", "HI");
  assert_eq!(world.get("hello").value.as_deref(), Some("HELLO"));
  assert_eq!(world.get("hi").value.as_deref(), Some("HI"));

  world.entry("hello", "HELLO AGAIN");
  world.evict("hi");
  assert_eq!(world.get("hi").value, None);
  assert_eq!(world.get("hello").value.as_deref(), Some("HELLO AGAIN"), "evicting hi keeps the last hello");
  world.kit.shutdown_test_kit();
}

#[test]
fn every_key_reaches_the_routee_that_holds_it() {
  let mut world = CacheWorld::new("typed-consistent-hashing-keys");
  let keys: Vec<String> = (0..KEYS).map(|index| format!("key-{index}")).collect();
  for key in &keys {
    world.entry(key, &key.to_uppercase());
  }
  let stored: Vec<Option<String>> = keys.iter().map(|key| Some(key.to_uppercase())).collect();
  assert_eq!(world.values(&keys), stored, "Get uses the same hash key as Entry");

  let (evicted, kept) = keys.split_at(keys.len() / 2);
  for key in evicted {
    world.evict(key);
  }
  assert_eq!(world.values(evicted), vec![None; evicted.len()], "Evict reaches the routee that holds the key");
  assert_eq!(world.values(kept), stored[evicted.len()..], "the other keys stay");
  world.kit.shutdown_test_kit();
}

#[test]
fn each_key_stays_on_one_routee_and_the_keys_are_split_over_routees() {
  let mut world = CacheWorld::new("typed-consistent-hashing-routees");
  let routees =
    |world: &CacheWorld| -> Vec<String> { (0..KEYS).map(|index| world.get(&format!("key-{index}")).routee).collect() };
  let first = routees(&world);
  assert_eq!(routees(&world), first, "a key always reaches the same routee");

  let distinct: BTreeSet<&String> = first.iter().collect();
  assert!(distinct.len() > 1, "all keys reached {distinct:?}");
  world.kit.shutdown_test_kit();
}
