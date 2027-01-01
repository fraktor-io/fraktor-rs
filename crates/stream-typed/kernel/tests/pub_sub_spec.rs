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

//! Apache Pekko v2.0.0: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala.

extern crate fraktor_actor;

mod dsl_graph {
  mod connect;

  pub(super) use connect::connect;
}

mod pub_sub {
  mod graph;

  pub(super) use graph::{await_subscribers, publish, Payload, Subscription};
}

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, pubsub::topic::Topic};
use fraktor_stream_kernel::kernel::{operators::OverflowStrategy, stage_actor::StreamSupervisor};
use fraktor_stream_typed_kernel::pub_sub::PubSub;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use pub_sub::{await_subscribers, publish, Payload, Subscription};

#[test]
fn emit_messages_from_the_topic() {
  let mut kit = ActorTestKit::new("PubSubSource");
  let sup = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
  let topic = kit.spawn(Topic::create::<Payload>("my-topic-1"));
  let source = PubSub::source(topic.clone(), 100, OverflowStrategy::Fail);
  let mut stream = Subscription::start(&sup, &source);
  await_subscribers(&kit, &topic, 1);
  topic.tell(Topic::publish(Arc::new("published".into())));
  assert!(!stream.receive(&sup), "unexpected stream failure");
  assert_eq!(stream.pull().as_str(), "published");
  stream.cancel();
  await_subscribers(&kit, &topic, 0);
  kit.shutdown_test_kit();
}

#[test]
fn publish_messages() {
  let mut kit = ActorTestKit::new("PubSubSink");
  let sup = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
  let topic = kit.spawn(Topic::create::<Payload>("my-topic-2"));
  let subscriber = kit.create_test_probe::<Payload>();
  topic.tell(Topic::subscribe(subscriber.actor_ref().clone()));
  await_subscribers(&kit, &topic, 1);
  publish(&sup, &PubSub::sink(topic), Arc::new("published".into()));
  assert_eq!(subscriber.receive_message().as_str(), "published");
  kit.shutdown_test_kit();
}

#[test]
fn materializations_subscribe_independently() {
  let mut kit = ActorTestKit::new("PubSubMaterializations");
  let sup = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
  let topic = kit.spawn(Topic::create::<Payload>("shared"));
  let source = PubSub::source(topic.clone(), 2, OverflowStrategy::Fail);
  let sink = PubSub::sink(topic.clone());
  let mut first = Subscription::start(&sup, &source);
  await_subscribers(&kit, &topic, 1);
  publish(&sup, &sink, Arc::new("before".into()));
  assert!(!first.receive(&sup));
  let mut second = Subscription::start(&sup, &source);
  await_subscribers(&kit, &topic, 2);
  publish(&sup, &sink, Arc::new("both".into()));
  assert!(!first.receive(&sup));
  assert!(!second.receive(&sup));
  assert_eq!(first.pull().as_str(), "before");
  assert_eq!(first.pull().as_str(), "both");
  assert_eq!(second.pull().as_str(), "both");
  first.cancel();
  await_subscribers(&kit, &topic, 1);
  publish(&sup, &sink, Arc::new("after".into()));
  assert!(!second.receive(&sup));
  assert_eq!(second.pull().as_str(), "after");
  second.cancel();
  await_subscribers(&kit, &topic, 0);
  kit.shutdown_test_kit();
}

#[test]
#[should_panic(expected = "Backpressure overflowStrategy not supported")]
fn rejects_backpressure_at_construction() {
  drop(PubSub::source::<String>(ActorRef::ignore(), 1, OverflowStrategy::Backpressure));
}
