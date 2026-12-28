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

//! Typed publish-subscribe `Topic` (`#start-topic`, `#subscribe`, `#publish`).
//!
//! Teaches:
//! - Starting a typed pub-sub `Topic` actor via `Topic::create` (`#start-topic`)
//! - Subscribing and unsubscribing typed actors via `Topic::subscribe` / `Topic::unsubscribe`
//!   and confirming readiness with `Topic::get_topic_stats` (`#subscribe`)
//! - Publishing messages locally and across multiple topic instances backed by `Receptionist`
//!   (`#publish`)
//!
//! The actors and protocol live in `fraktor_examples::typed_pubsub_topic`, so this example and
//! its tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/pubsub/PubSubExample.scala`
//! (`#start-topic`, `#subscribe`, `#publish`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_pubsub_topic`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::pubsub::topic::{Topic, TopicStats};
use fraktor_examples::{
  run_example,
  typed_pubsub_topic::{subscriber, topic_behavior, SubscriberEvent, TopicMessage, DEFAULT_TOPIC_NAME},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-pubsub-topic", setup);
  let settings = kit.test_kit_settings();

  // 1. #start-topic
  let topic = kit.spawn_named(topic_behavior(DEFAULT_TOPIC_NAME), "my-topic");
  let peer_topic = kit.spawn_named(topic_behavior(DEFAULT_TOPIC_NAME), "my-topic-peer");
  writeln!(out, "[start-topic] name={DEFAULT_TOPIC_NAME}")?;

  // 2. #subscribe
  let sub1_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub2_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub1 = kit.spawn_named(subscriber("sub-1", sub1_probe.actor_ref().clone()), "sub-1");
  let sub2 = kit.spawn_named(subscriber("sub-2", sub2_probe.actor_ref().clone()), "sub-2");

  topic.tell(Topic::subscribe(sub1));
  topic.tell(Topic::subscribe(sub2.clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  let stats = loop {
    topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let stats = stats_probe.receive_message();
    if stats.local_subscriber_count() == 2 && stats.topic_instance_count() == 1 {
      break stats;
    }
  };
  loop {
    peer_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    if stats_probe.receive_message().topic_instance_count() == 1 {
      break;
    }
  }
  writeln!(
    out,
    "[subscribe] local_subscribers={} topic_instances={}",
    stats.local_subscriber_count(),
    stats.topic_instance_count()
  )?;

  // 3. #publish (direct topic instance)
  topic.tell(Topic::publish(TopicMessage::new("hello pubsub")));
  let ev1 = sub1_probe.receive_message();
  let ev2 = sub2_probe.receive_message();
  writeln!(out, "[publish] subscriber={} message={}", ev1.subscriber(), ev1.message().text())?;
  writeln!(out, "[publish] subscriber={} message={}", ev2.subscriber(), ev2.message().text())?;

  // 4. #publish (across peer topic instance sharing the same topic name)
  peer_topic.tell(Topic::publish(TopicMessage::new("cross-instance broadcast")));
  let peer_ev1 = sub1_probe.receive_message();
  let peer_ev2 = sub2_probe.receive_message();
  writeln!(out, "[publish:peer-topic] subscriber={} message={}", peer_ev1.subscriber(), peer_ev1.message().text())?;
  writeln!(out, "[publish:peer-topic] subscriber={} message={}", peer_ev2.subscriber(), peer_ev2.message().text())?;

  // 5. Unsubscribe one subscriber and verify only the remaining subscriber receives the publish
  topic.tell(Topic::unsubscribe(sub2));
  let subscribers = loop {
    topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let subscribers = stats_probe.receive_message().local_subscriber_count();
    if subscribers == 1 {
      break subscribers;
    }
  };
  writeln!(out, "[unsubscribe] local_subscribers={subscribers}")?;

  topic.tell(Topic::publish(TopicMessage::new("only sub-1")));
  let after_ev1 = sub1_probe.receive_message();
  sub2_probe.expect_no_message_within(settings.dilated(Duration::from_millis(100)));
  writeln!(
    out,
    "[publish:after-unsubscribe] subscriber={} message={}",
    after_ev1.subscriber(),
    after_ev1.message().text()
  )?;

  kit.stop(&topic);
  kit.stop(&peer_topic);
  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
