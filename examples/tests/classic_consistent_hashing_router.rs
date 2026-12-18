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
//! Checks that the consistent hashing cache sends each key's messages to one routee.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  message::Message,
  routing::consistent_hashing::ConsistentHashableEnvelope,
};
use fraktor_examples::classic_consistent_hashing_router::{cache_pool_props, Entry, Evict, Get};

struct CacheWorld {
  system: ActorSystem,
  cache: ActorRef,
  probe: ActorRef,
  replies: Arc<Mutex<Vec<Message>>>,
}

impl CacheWorld {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let probe = system.function_ref("probe", {
      let replies = Arc::clone(&replies);
      move |_, message| replies.lock().unwrap().push(message)
    });
    let cache = system.actor_of_named(cache_pool_props(10), "cache").expect("cache pool starts");
    system.run_until_idle();
    Self { system, cache, probe, replies }
  }

  fn entry(&mut self, key: &str, value: &str) {
    let entry = Entry { key: String::from(key), value: String::from(value) };
    self.cache.tell(ConsistentHashableEnvelope::new(entry, key), self.probe.clone());
    self.system.run_until_idle();
  }

  fn evict(&mut self, key: &str) {
    self.cache.tell(Evict { key: String::from(key) }, self.probe.clone());
    self.system.run_until_idle();
  }

  fn get(&mut self, key: &str) -> Option<String> {
    self.cache.tell(Message::from_hashable(Get { key: String::from(key) }), self.probe.clone());
    self.system.run_until_idle();
    let reply = self.replies.lock().unwrap().pop().expect("the cache replies to Get");
    reply.downcast_ref::<Option<String>>().expect("Get is answered with Option<String>").clone()
  }

  fn terminate(mut self) {
    let _terminated = self.system.terminate();
    self.system.run_until_idle();
  }
}

#[test]
fn get_finds_the_entry_and_evict_removes_it() {
  let mut world = CacheWorld::new("consistent-hashing-doc");
  world.entry("hello", "HELLO");
  world.entry("hi", "HI");

  assert_eq!(world.get("hello"), Some(String::from("HELLO")));
  assert_eq!(world.get("hi"), Some(String::from("HI")));

  world.evict("hi");
  assert_eq!(world.get("hi"), None);
  assert_eq!(world.get("hello"), Some(String::from("HELLO")), "evicting hi keeps hello");
  world.terminate();
}

#[test]
fn every_key_reaches_the_routee_that_holds_it() {
  let mut world = CacheWorld::new("consistent-hashing-keys");
  let keys: Vec<String> = (0..40).map(|index| format!("key-{index}")).collect();
  for key in &keys {
    world.entry(key, &key.to_uppercase());
  }

  let found: Vec<Option<String>> = keys.iter().map(|key| world.get(key)).collect();
  let expected: Vec<Option<String>> = keys.iter().map(|key| Some(key.to_uppercase())).collect();
  assert_eq!(found, expected, "Get uses the same hash key as the Entry envelope");

  let (evicted, kept) = keys.split_at(keys.len() / 2);
  for key in evicted {
    world.evict(key);
  }
  let after_evict: Vec<Option<String>> = keys.iter().map(|key| world.get(key)).collect();
  let expected_after: Vec<Option<String>> =
    evicted.iter().map(|_| None).chain(kept.iter().map(|key| Some(key.to_uppercase()))).collect();
  assert_eq!(after_evict, expected_after, "the hash mapping sends Evict to the routee that holds the key");
  world.terminate();
}
