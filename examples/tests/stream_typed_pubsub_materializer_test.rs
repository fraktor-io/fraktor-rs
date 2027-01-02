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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the streams and the actor of the `stream_typed_pubsub_materializer` example.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  context::ActorContext,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_typed_pubsub_materializer::{headlines, news_desk, publish_to, subscriber_counter, CloseDesk},
};
use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::{AbruptTerminationError, StreamError},
};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::typed_stream_kit::{drain, failure_of, settle, texts, with_streams, LIMIT};

fn await_subscribers(kit: &ActorTestKit, topic: &ActorRef<TopicCommand<String>>, count: usize) {
  let stats = kit.create_test_probe::<TopicStats>();
  stats.await_assert_within(LIMIT, || {
    topic.tell(Topic::get_topic_stats(stats.actor_ref().clone()));
    assert_eq!(stats.receive_message().local_subscriber_count(), count);
  });
}

#[test]
fn each_subscribed_stream_reads_what_a_stream_publishes() {
  with_streams("Headlines", |kit, materializer| {
    let topic = kit.spawn(Topic::create::<String>("headlines"));
    let readers = [CollectingSubscriber::new(), CollectingSubscriber::new()];
    for reader in &readers {
      let source = headlines(topic.clone());
      source.run_with(&reader.sink(), materializer.stream_materializer()).expect("the stream runs");
    }
    await_subscribers(kit, &topic, 2);
    readers.iter().for_each(|reader| drain(materializer, reader));

    // The end of the first publishing stream leaves the topic open for the second one.
    for text in ["rain", "wind"] {
      let news = Source::single(text.to_owned());
      news.run_with(&publish_to(topic.clone()), materializer.stream_materializer()).expect("the stream runs");
      settle(materializer);
    }

    for reader in &readers {
      assert_eq!(reader.items(), texts(&["rain", "wind"]));
      assert!(reader.end().is_none());
    }
  });
}

#[test]
fn a_slow_reader_keeps_the_two_newest_headlines() {
  with_streams("SlowReader", |kit, materializer| {
    let topic = kit.spawn(Topic::create::<String>("headlines"));
    let reader = CollectingSubscriber::new();
    let source = headlines(topic.clone());
    source.run_with(&reader.sink(), materializer.stream_materializer()).expect("the stream runs");
    await_subscribers(kit, &topic, 1);

    for text in ["rain", "wind", "snow", "sun"] {
      topic.tell(Topic::publish(text.to_owned()));
    }
    drain(materializer, &reader);

    assert_eq!(reader.items(), texts(&["snow", "sun"]));
  });
}

#[test]
fn closing_the_desk_aborts_only_its_own_stream() {
  with_streams("DeskCloses", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let topic = kit.spawn(Topic::create::<String>("headlines"));
    let (archive, desk) = (CollectingSubscriber::new(), CollectingSubscriber::new());
    let source = headlines(topic.clone());
    source.run_with(&archive.sink(), materializer.stream_materializer()).expect("the stream runs");
    let actor =
      news_desk(topic.clone(), desk.sink(), StreamTypedBundle::actor_materializer, output.actor_ref().clone());
    let actor = kit.spawn(actor);
    assert_eq!(output.receive_message_within(LIMIT), "the desk is open");
    await_subscribers(kit, &topic, 2);

    actor.tell(CloseDesk);
    assert_eq!(output.receive_message_within(LIMIT), "the desk closes");
    output.expect_terminated_within(&actor, LIMIT);
    await_subscribers(kit, &topic, 1);

    let error = failure_of(&desk);
    assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{error:?}");
    assert!(archive.end().is_none());
    assert!(!materializer.is_shutdown());

    materializer.shutdown();
    await_subscribers(kit, &topic, 0);
    let error = failure_of(&archive);
    assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{error:?}");
  });
}

#[test]
fn a_desk_without_a_materializer_reports_the_error_and_stops() {
  with_streams("DeskRefused", |kit, _| {
    let output = kit.create_test_probe::<String>();
    let topic = kit.spawn(Topic::create::<String>("headlines"));
    let reader = CollectingSubscriber::new();
    let refuse = |_: &mut dyn ActorContext<CloseDesk>| Err(StreamError::from_message("no materializer"));
    let actor = kit.spawn(news_desk(topic, reader.sink(), refuse, output.actor_ref().clone()));

    assert_eq!(output.receive_message_within(LIMIT), "the desk did not open: no materializer");
    output.expect_terminated_within(&actor, LIMIT);
  });
}

#[test]
fn the_counter_reports_the_subscribers_of_the_topic() {
  with_streams("Counter", |kit, _| {
    let output = kit.create_test_probe::<String>();
    let reader = kit.create_test_probe::<String>();
    let topic = kit.spawn(Topic::create::<String>("headlines"));
    let counter = kit.spawn(subscriber_counter(output.actor_ref().clone()));
    topic.tell(Topic::subscribe(reader.actor_ref().clone()));
    await_subscribers(kit, &topic, 1);

    topic.tell(Topic::get_topic_stats(counter));

    assert_eq!(output.receive_message_within(LIMIT), "subscribers: 1");
  });
}
