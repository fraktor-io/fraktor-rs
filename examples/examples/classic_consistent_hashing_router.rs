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
//! Consistent hashing pool: a cache split over routees by key.
//!
//! Teaches:
//! - Building a consistent hashing pool with `PoolKind::ConsistentHashing` and
//!   `RouterConfig::with_hash_mapping`
//! - The three ways a message names its hash key: `ConsistentHashable` on the message (`Get`), the
//!   pool's `ConsistentHashMapping` (`Evict`), and a `ConsistentHashableEnvelope` (`Entry`)
//! - Messages with the same key reach the same routee, so a `Get` finds the routee's `Entry`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/routing/ConsistentHashingRouterDocSpec.scala` (`#cache-actor`,
//!   `#consistent-hashing-router`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_consistent_hashing_router`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::ConsistentHashableEnvelope;
use fraktor_examples::{
  classic_consistent_hashing_router::{cache_pool_props, Entry, Evict, Get},
  run_example,
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn reply_text(replies: &Mutex<Vec<Message>>) -> io::Result<String> {
  let reply = replies.lock().map_err(|_| io::Error::other("reply lock poisoned"))?.pop();
  let reply = reply.ok_or_else(|| io::Error::other("the cache did not reply"))?;
  let value = reply.downcast_ref::<Option<String>>().ok_or_else(|| io::Error::other("reply was not Option<String>"))?;
  Ok(format!("{value:?}"))
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system =
    ActorSystem::with_setup("classic-consistent-hashing-router", Arc::new(ChannelBoundary::new()), setup);
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let reply_to = system.function_ref("reply-to", {
    let replies = Arc::clone(&replies);
    move |_, message| {
      if let Ok(mut replies) = replies.lock() {
        replies.push(message);
      }
    }
  });
  let cache = system
    .actor_of_named(cache_pool_props(10), "cache")
    .map_err(|err| io::Error::other(format!("cache creation failed: {err:?}")))?;

  let entry = |key: &str, value: &str| Entry { key: String::from(key), value: String::from(value) };
  cache.tell(ConsistentHashableEnvelope::new(entry("hello", "HELLO"), "hello"), reply_to.clone());
  cache.tell(ConsistentHashableEnvelope::new(entry("hi", "HI"), "hi"), reply_to.clone());

  cache.tell(Message::from_hashable(Get { key: String::from("hello") }), reply_to.clone());
  system.run_until_idle();
  writeln!(out, "get hello: {}", reply_text(&replies)?)?;

  cache.tell(Message::from_hashable(Get { key: String::from("hi") }), reply_to.clone());
  system.run_until_idle();
  writeln!(out, "get hi: {}", reply_text(&replies)?)?;

  cache.tell(Evict { key: String::from("hi") }, reply_to.clone());
  cache.tell(Message::from_hashable(Get { key: String::from("hi") }), reply_to);
  system.run_until_idle();
  writeln!(out, "get hi after evict: {}", reply_text(&replies)?)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(TIMEOUT)
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
