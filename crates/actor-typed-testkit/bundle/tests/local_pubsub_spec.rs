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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/pubsub/LocalPubSubSpec.scala`
//! (all 4 cases, #432).

use std::time::Duration;

use fraktor_actor_typed_kernel::pubsub::topic::{Topic, TopicStats};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

// LocalPubSubSpec.scala L27-53: "publish to all local subscriber actors of a topic"
#[test]
fn publish_to_all_local_subscriber_actors_of_a_topic() {
  let mut kit = ActorTestKit::new("LocalPubSubSpec1");
  let fruit_topic = kit.spawn(Topic::create::<String>("fruit1"));

  let probe1 = kit.create_test_probe::<String>();
  let probe2 = kit.create_test_probe::<String>();
  let probe3 = kit.create_test_probe::<String>();

  fruit_topic.tell(Topic::subscribe(probe1.actor_ref().clone()));
  fruit_topic.tell(Topic::subscribe(probe2.actor_ref().clone()));
  fruit_topic.tell(Topic::subscribe(probe3.actor_ref().clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  stats_probe.await_assert_default(|| {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let stats = stats_probe.receive_message();
    assert_eq!(stats.local_subscriber_count(), 3);
    assert_eq!(stats.topic_instance_count(), 1);
  });

  fruit_topic.tell(Topic::publish(String::from("banana")));
  probe1.expect_message(String::from("banana"));
  probe2.expect_message(String::from("banana"));
  probe3.expect_message(String::from("banana"));

  kit.stop(&fruit_topic);
  kit.shutdown_test_kit();
}

// LocalPubSubSpec.scala L55-88: "publish to all subscriber actors across several instances of the same topic"
#[test]
fn publish_to_all_subscriber_actors_across_several_instances_of_the_same_topic() {
  let mut kit = ActorTestKit::new("LocalPubSubSpec2");
  let fruit_topic1 = kit.spawn(Topic::create::<String>("fruit2"));
  let fruit_topic2 = kit.spawn(Topic::create::<String>("fruit2"));

  let probe1 = kit.create_test_probe::<String>();
  let probe2 = kit.create_test_probe::<String>();
  let probe3 = kit.create_test_probe::<String>();

  fruit_topic2.tell(Topic::subscribe(probe1.actor_ref().clone()));
  fruit_topic2.tell(Topic::subscribe(probe2.actor_ref().clone()));
  fruit_topic2.tell(Topic::subscribe(probe3.actor_ref().clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  stats_probe.await_assert_default(|| {
    fruit_topic2.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().local_subscriber_count(), 3);
  });
  stats_probe.await_assert_default(|| {
    fruit_topic1.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().topic_instance_count(), 1);
  });

  fruit_topic1.tell(Topic::publish(String::from("apple")));
  probe1.expect_message(String::from("apple"));
  probe2.expect_message(String::from("apple"));
  probe3.expect_message(String::from("apple"));

  kit.stop(&fruit_topic1);
  kit.stop(&fruit_topic2);
  kit.shutdown_test_kit();
}

// LocalPubSubSpec.scala L90-120: "doesn't publish across topics unsubscribe"
#[test]
fn does_not_publish_across_topics() {
  let mut kit = ActorTestKit::new("LocalPubSubSpec3");
  let fruit_topic = kit.spawn(Topic::create::<String>("fruit3"));
  let veggie_topic = kit.spawn(Topic::create::<String>("veggies"));

  let probe1 = kit.create_test_probe::<String>();
  fruit_topic.tell(Topic::subscribe(probe1.actor_ref().clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  stats_probe.await_assert_default(|| {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().local_subscriber_count(), 1);
  });
  stats_probe.await_assert_default(|| {
    veggie_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().topic_instance_count(), 0);
  });

  veggie_topic.tell(Topic::publish(String::from("carrot")));
  probe1.expect_no_message_within(kit.test_kit_settings().dilated(Duration::from_millis(200)));

  kit.stop(&fruit_topic);
  kit.stop(&veggie_topic);
  kit.shutdown_test_kit();
}

// LocalPubSubSpec.scala L122-149: "doesn't publish after unsubscribe"
#[test]
fn does_not_publish_after_unsubscribe() {
  let mut kit = ActorTestKit::new("LocalPubSubSpec4");
  let fruit_topic = kit.spawn(Topic::create::<String>("fruit4"));

  let probe1 = kit.create_test_probe::<String>();
  fruit_topic.tell(Topic::subscribe(probe1.actor_ref().clone()));

  let stats_probe = kit.create_test_probe::<TopicStats>();
  stats_probe.await_assert_default(|| {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().local_subscriber_count(), 1);
  });

  fruit_topic.tell(Topic::unsubscribe(probe1.actor_ref().clone()));
  stats_probe.await_assert_default(|| {
    fruit_topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    assert_eq!(stats_probe.receive_message().local_subscriber_count(), 0);
  });

  fruit_topic.tell(Topic::publish(String::from("orange")));
  probe1.expect_no_message_within(kit.test_kit_settings().dilated(Duration::from_millis(200)));

  kit.stop(&fruit_topic);
  kit.shutdown_test_kit();
}
