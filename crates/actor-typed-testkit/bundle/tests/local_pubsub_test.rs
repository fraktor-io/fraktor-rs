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

//! Additional local typed PubSub `Topic` tests covering subscriber termination
//! cleanup and empty-topic `Dropped` events (#432).

use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  pubsub::topic::{Topic, TopicStats},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

// TopicImpl.scala L145-153: dead subscribers are cleaned up on Terminated and
// the topic deregisters from Receptionist when the last subscriber terminates.
#[test]
fn cleans_up_dead_subscriber_on_terminated_and_deregisters_when_last_dies() {
  let mut kit = ActorTestKit::new("LocalPubSubTestTerminated");
  let topic = kit.spawn(Topic::create::<String>("fruit-terminated"));

  let forward_probe = kit.create_test_probe::<String>();
  let forward_ref = forward_probe.actor_ref().clone();
  let subscriber = kit.spawn(Behaviors::receive_message(move |msg: String| {
    forward_ref.tell(msg);
    Behaviors::same()
  }));

  topic.tell(Topic::subscribe(subscriber.clone()));
  let stats_probe = kit.create_test_probe::<TopicStats>();
  stats_probe.await_assert_default(|| {
    topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let stats = stats_probe.receive_message();
    assert_eq!(stats.local_subscriber_count(), 1);
    assert_eq!(stats.topic_instance_count(), 1);
  });

  kit.stop(&subscriber);
  stats_probe.await_assert_default(|| {
    topic.tell(Topic::get_topic_stats(stats_probe.actor_ref().clone()));
    let stats = stats_probe.receive_message();
    assert_eq!(stats.local_subscriber_count(), 0);
    assert_eq!(stats.topic_instance_count(), 0);
  });

  kit.stop(&topic);
  kit.shutdown_test_kit();
}

// TopicImpl.scala L93-97: publishing with no subscribers emits Dropped.
#[test]
fn publishes_dropped_event_when_publishing_with_no_subscribers() {
  let mut kit = ActorTestKit::new("LocalPubSubTestDropped");
  let dropped_probe = kit.create_dropped_message_probe();
  let topic = kit.spawn(Topic::create::<String>("fruit-empty"));

  topic.tell(Topic::publish(String::from("orphan")));
  let dropped = dropped_probe.receive_message();
  assert_eq!(dropped.reason(), "No topic subscribers known");
  assert_eq!(dropped.with_message::<String, _>(|msg| msg == "orphan"), Some(true));

  kit.stop(&topic);
  kit.shutdown_test_kit();
}
