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

//! Integration tests for `fraktor_examples::typed_pubsub_topic`.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/pubsub/PubSubExample.scala`
//! (`#start-topic`, `#subscribe`, `#publish`).
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_pubsub_topic_test`

use std::time::Duration;

use fraktor_actor_typed_kernel::pubsub::topic::{Topic, TopicStats};
use fraktor_examples::typed_pubsub_topic::{
  subscriber, topic_behavior, SubscriberEvent, TopicMessage, DEFAULT_TOPIC_NAME,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn publish_delivers_to_all_local_subscribers() {
  let mut kit = ActorTestKit::new("typed-pubsub-local-test");
  let topic = kit.spawn_named(topic_behavior(DEFAULT_TOPIC_NAME), "topic");

  let sub1_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub2_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub1 = kit.spawn_named(subscriber("sub-1", sub1_probe.actor_ref().clone()), "sub-1");
  let sub2 = kit.spawn_named(subscriber("sub-2", sub2_probe.actor_ref().clone()), "sub-2");

  topic.tell(Topic::subscribe(sub1));
  topic.tell(Topic::subscribe(sub2));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  loop {
    topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let stats = stats_probe.receive_message();
    if stats.local_subscriber_count() == 2 && stats.topic_instance_count() == 1 {
      break;
    }
  }

  topic.tell(Topic::publish(TopicMessage::new("banana")));
  sub1_probe.expect_message(SubscriberEvent::new("sub-1", TopicMessage::new("banana")));
  sub2_probe.expect_message(SubscriberEvent::new("sub-2", TopicMessage::new("banana")));

  kit.stop(&topic);
  kit.shutdown_test_kit();
}

#[test]
fn publish_broadcasts_across_peer_topic_instances() {
  let mut kit = ActorTestKit::new("typed-pubsub-peer-test");
  let topic_pub = kit.spawn_named(topic_behavior("shared-topic"), "topic-pub");
  let topic_sub = kit.spawn_named(topic_behavior("shared-topic"), "topic-sub");

  let sub_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub = kit.spawn_named(subscriber("peer-sub", sub_probe.actor_ref().clone()), "peer-sub");
  topic_sub.tell(Topic::subscribe(sub));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  loop {
    topic_sub.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    if stats_probe.receive_message().local_subscriber_count() == 1 {
      break;
    }
  }
  loop {
    topic_pub.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    if stats_probe.receive_message().topic_instance_count() == 1 {
      break;
    }
  }

  topic_pub.tell(Topic::publish(TopicMessage::new("apple")));
  sub_probe.expect_message(SubscriberEvent::new("peer-sub", TopicMessage::new("apple")));

  kit.stop(&topic_pub);
  kit.stop(&topic_sub);
  kit.shutdown_test_kit();
}

#[test]
fn unsubscribe_and_distinct_topics_do_not_receive_messages() {
  let mut kit = ActorTestKit::new("typed-pubsub-isolation-test");
  let settings = kit.test_kit_settings();
  let fruit_topic = kit.spawn_named(topic_behavior("fruit"), "fruit-topic");
  let veggie_topic = kit.spawn_named(topic_behavior("veggies"), "veggie-topic");

  let sub_probe = kit.create_test_probe::<SubscriberEvent>();
  let sub = kit.spawn_named(subscriber("fruit-sub", sub_probe.actor_ref().clone()), "fruit-sub");
  fruit_topic.tell(Topic::subscribe(sub.clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  loop {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    if stats_probe.receive_message().local_subscriber_count() == 1 {
      break;
    }
  }

  veggie_topic.tell(Topic::publish(TopicMessage::new("carrot")));
  sub_probe.expect_no_message_within(settings.dilated(Duration::from_millis(150)));

  fruit_topic.tell(Topic::unsubscribe(sub));
  loop {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    if stats_probe.receive_message().local_subscriber_count() == 0 {
      break;
    }
  }

  fruit_topic.tell(Topic::publish(TopicMessage::new("orange")));
  sub_probe.expect_no_message_within(settings.dilated(Duration::from_millis(150)));

  kit.stop(&fruit_topic);
  kit.stop(&veggie_topic);
  kit.shutdown_test_kit();
}
