// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `BroadcastHub.sink` (`Hub.scala:487,512,530`) in running graphs: cases of `HubSpec.scala:465-656` and
//! the publish-subscribe channel of `HubsDocSpec.scala:79-113`.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  hub::{broadcast::BroadcastHub, merge::MergeHub},
  io::IllegalArgumentError,
  materializer::StreamMaterializer,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink, TestSubscriber};

use crate::support::started_system_with_dispatchers;

type Probe<T> = Arc<TestSubscriber<T>>;

fn started(name: &str) -> (ActorSystem, StreamMaterializer) {
  started_system_with_dispatchers(name, &[])
}

fn hub_after(consumers: usize, buffer: usize) -> BroadcastHub<i32> {
  BroadcastHub::starting_after(consumers, buffer).expect("a valid buffer size")
}

fn attach<T: Send + 'static>(source: &Source<T, NotUsed>, materializer: &StreamMaterializer) -> Probe<T> {
  source.run_with(&TestSink::probe(), materializer).expect("the consumer runs")
}

/// `HubSpec.scala:465-472`.
#[test]
fn broadcast_all_elements_to_all_consumers() {
  let (_system, materializer) = started("BroadcastHubSinkFanOut");
  let numbers = Source::from_vec((1..=10).collect());
  let broadcast = numbers.run_with(&hub_after(3, 256).sink(), &materializer).expect("the hub runs");

  let consumers = [(); 3].map(|()| attach(&broadcast, &materializer));
  for consumer in &consumers {
    consumer.request(11).expect_next_n_elements(1..=10).expect_complete();
  }
}

/// `Hub.scala:530`: without an argument the hub waits for no consumer and buffers 256 elements. There are
/// more, because a hub that completes without a consumer keeps none (`Hub.scala:801-812`).
#[test]
fn the_default_hub_hands_its_elements_to_its_only_consumer() {
  let (_system, materializer) = started("BroadcastHubSinkDefault");
  let numbers = Source::from_vec((1..=300).collect());
  let broadcast = numbers.run_with(&BroadcastHub::<i32>::default().sink(), &materializer).expect("the hub runs");
  attach(&broadcast, &materializer).request(301).expect_next_n_elements(1..=300).expect_complete();
}

/// `Hub.scala:474-475`: every materialization of the sink is a hub of its own.
#[test]
fn every_run_of_the_sink_is_a_hub_of_its_own() {
  let (_system, materializer) = started("BroadcastHubSinkReuse");
  let sink = BroadcastHub::new(8).expect("a valid buffer size").sink();
  let first = Source::from_vec((1..=10).collect()).run_with(&sink, &materializer).expect("the first hub runs");
  let second = Source::from_vec((11..=20).collect()).run_with(&sink, &materializer).expect("the second hub runs");

  attach(&first, &materializer).request(11).expect_next_n_elements(1..=10).expect_complete();
  attach(&second, &materializer).request(11).expect_next_n_elements(11..=20).expect_complete();
}

/// `HubsDocSpec.scala:79-113`: producers and subscribers join and leave a running channel.
#[test]
fn a_merge_hub_before_a_broadcast_hub_is_a_publish_subscribe_channel() {
  let (_system, materializer) = started("BroadcastHubSinkChannel");
  let (sink, source): (Sink<i32, NotUsed>, Source<i32, NotUsed>) = MergeHub::new(16)
    .expect("a valid buffer size")
    .source()
    .to_mat(hub_after(2, 256).sink(), Keep::both)
    .run(&materializer)
    .expect("the channel runs");
  let publish = |elements: Vec<i32>| {
    Source::from_vec(elements).run_with(&sink, &materializer).expect("the producer runs");
  };

  let (staying, leaving) = (attach(&source, &materializer), attach(&source, &materializer));
  staying.request(100);
  leaving.request(100);
  publish((1..=5).collect());
  publish((6..=10).collect());
  let mut received = staying.expect_next_n(10);
  assert_eq!(leaving.expect_next_n(10), received, "the subscribers saw different orders");
  received.sort_unstable();
  assert!(received.into_iter().eq(1..=10));

  // The channel outlives its producers and a subscriber.
  leaving.cancel();
  publish(vec![11, 12]);
  staying.expect_next_n_elements([11, 12]);
  staying.cancel();
}

/// `HubSpec.scala:590-618`.
#[test]
fn signal_the_error_of_the_producer_to_every_consumer() {
  let (_system, materializer) = started("BroadcastHubSinkError");
  let upstream = TestPublisher::probe();
  let broadcast =
    Source::from_publisher(upstream.clone()).run_with(&hub_after(2, 8).sink(), &materializer).expect("the hub runs");
  let consumers = [(); 2].map(|()| attach(&broadcast, &materializer));
  consumers[0].request(4);
  consumers[1].request(8);
  (1..=8).for_each(|element| upstream.send_next(element));
  consumers[0].expect_next_n_elements(1..=4);
  consumers[1].expect_next_n_elements(1..=8);

  // It overtakes the elements that the first consumer has not asked for.
  upstream.send_error(StreamError::from_message("Failed"));
  for consumer in &consumers {
    assert_eq!(consumer.expect_error().to_string(), "Failed");
  }
}

/// `HubSpec.scala:620-645`.
#[test]
fn remember_the_completion_for_later_consumers() {
  let (_system, materializer) = started("BroadcastHubSinkCompleted");
  let upstream = TestPublisher::<i32>::probe();
  let broadcast =
    Source::from_publisher(upstream.clone()).run_with(&hub_after(0, 8).sink(), &materializer).expect("the hub runs");
  let early = attach(&broadcast, &materializer);
  upstream.expect_request();
  upstream.send_complete();
  early.request(1).expect_complete();
  attach(&broadcast, &materializer).request(1).expect_complete();
}

/// `HubSpec.scala:647-656`.
#[test]
fn remember_the_error_for_later_consumers() {
  let (_system, materializer) = started("BroadcastHubSinkFailed");
  let failed = Source::<i32>::failed(StreamError::from_message("Fail!"));
  let broadcast = failed.run_with(&hub_after(0, 8).sink(), &materializer).expect("the hub runs");
  for _ in 0..2 {
    let late = attach(&broadcast, &materializer);
    late.expect_subscription();
    assert_eq!(late.expect_error().to_string(), "Fail!");
  }
}

/// `Hub.scala:544-546`.
#[test]
fn refuse_a_buffer_size_that_is_no_power_of_two_below_4096() {
  for (buffer, message) in [
    (0, "Buffer size must be positive"),
    (3, "Buffer size must be a power of two"),
    (4096, "Buffer size larger then 4095 is not allowed"),
  ] {
    let error = BroadcastHub::<i32>::new(buffer).map(BroadcastHub::sink).err().expect("an invalid buffer size");
    assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "{error}");
    assert!(error.to_string().contains(message), "{error}");
  }
  for buffer in [1, 2, 2048] {
    assert!(BroadcastHub::<i32>::new(buffer).map(BroadcastHub::sink).is_ok(), "{buffer}");
  }
}
