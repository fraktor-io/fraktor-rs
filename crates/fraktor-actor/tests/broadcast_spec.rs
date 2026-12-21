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

//! Regression tests for `BroadcastGroup` (`BroadcastSpec.scala` port, refs #269).

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct CountingWorker {
  name: &'static str,
  log: Arc<Mutex<Vec<(&'static str, &'static str)>>>,
  reply_with: Option<&'static str>,
}

impl Actor for CountingWorker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&payload) = message.downcast_ref::<&'static str>() {
      self.log.lock().unwrap().push((self.name, payload));
      if let Some(reply) = self.reply_with {
        let sender = context.sender();
        context.tell(&sender, reply);
      }
    };
    Ok(())
  }
}

#[test]
fn broadcast_group_delivers_tell_messages_to_all_routees() {
  let mut system = new_system("BroadcastGroupTell");
  let log = Arc::new(Mutex::new(Vec::new()));

  for name in ["w1", "w2", "w3", "w4"] {
    let log_ref = Arc::clone(&log);
    system
      .actor_of_named(Props::new(move || CountingWorker { name, log: Arc::clone(&log_ref), reply_with: None }), name)
      .expect("worker spawns");
  }

  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::Broadcast,
    vec!["/user/w1".into(), "/user/w2".into(), "/user/w3".into(), "/user/w4".into()],
  )));

  let dead_letters = system.dead_letters();
  router.tell("hello", dead_letters.clone());
  router.tell("world", dead_letters);
  system.run_until_idle();

  let entries = log.lock().unwrap();
  assert_eq!(entries.len(), 8);
  for name in ["w1", "w2", "w3", "w4"] {
    assert_eq!(entries.iter().filter(|&&(w, m)| w == name && m == "hello").count(), 1);
    assert_eq!(entries.iter().filter(|&&(w, m)| w == name && m == "world").count(), 1);
  }
}

#[test]
fn broadcast_group_delivers_ask_messages_and_returns_reply() {
  let mut system = new_system("BroadcastGroupAsk");
  let log = Arc::new(Mutex::new(Vec::new()));

  for name in ["w1", "w2", "w3", "w4"] {
    let log_ref = Arc::clone(&log);
    system
      .actor_of_named(
        Props::new(move || CountingWorker { name, log: Arc::clone(&log_ref), reply_with: Some("pong") }),
        name,
      )
      .expect("worker spawns");
  }

  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::Broadcast,
    vec!["/user/w1".into(), "/user/w2".into(), "/user/w3".into(), "/user/w4".into()],
  )));

  let ask = router.ask("ping");
  system.run_until_idle();

  let reply = ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("ask succeeds");
  assert_eq!(reply.downcast_ref::<&'static str>().copied(), Some("pong"));

  let entries = log.lock().unwrap();
  assert_eq!(entries.len(), 4);
  for name in ["w1", "w2", "w3", "w4"] {
    assert_eq!(entries.iter().filter(|&&(w, m)| w == name && m == "ping").count(), 1);
  }
}
