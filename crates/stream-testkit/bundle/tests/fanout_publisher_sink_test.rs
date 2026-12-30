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

//! What `Sink::as_publisher(true)` does when its subscribers or its system break the rules
//! (`SubscriberManagement.scala:114-281`, `FanoutPublisherBridgeStage.scala:143-158`).
//! `specs/interface/fanout_publisher_sink_contract.qnt` covers the subscribers that keep to them.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, setup::ActorSystemSetup};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, AbruptTerminationError, NormalShutdownError, StreamError},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher};

const REFUSED: &str = "the subscriber refuses the signal";

/// The signal that a subscriber answers with a failure.
#[derive(Clone, Copy, PartialEq)]
enum Refuses {
  Nothing,
  Subscription,
  Element,
  Panicking,
  Failure,
}

/// Notes its signals by name.
struct Reader {
  refuses: Refuses,
  signals: Mutex<Vec<String>>,
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
}

impl Reader {
  fn new(refuses: Refuses) -> Arc<Self> {
    Arc::new(Self { refuses, signals: Mutex::default(), subscription: Mutex::default() })
  }

  fn note(&self, signal: impl Into<String>) {
    self.signals.lock().expect("signals").push(signal.into());
  }

  fn signals(&self) -> Vec<String> {
    self.signals.lock().expect("signals").clone()
  }

  fn request(&self, elements: i64) {
    let subscription = self.subscription.lock().expect("subscription").clone();
    subscription.expect("a subscription").request(elements).expect("request");
  }
}

fn name_of(error: &StreamError) -> String {
  if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
    "the stage stopped".into()
  } else if error.downcast_ref::<AbruptTerminationError>().is_some() {
    "the system stopped".into()
  } else if error.downcast_ref::<NormalShutdownError>().is_some() {
    "shut down".into()
  } else {
    error.to_string()
  }
}

impl Subscriber<i32> for Reader {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().expect("subscription") = Some(subscription);
    self.note("subscribed");
    if self.refuses == Refuses::Subscription {
      return Err(StreamError::from_message(REFUSED));
    }
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.note(element.to_string());
    match self.refuses {
      | Refuses::Element => Err(StreamError::from_message(REFUSED)),
      | Refuses::Panicking => panic!("{REFUSED}"),
      | Refuses::Nothing | Refuses::Subscription | Refuses::Failure => Ok(()),
    }
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.note(name_of(&error));
    if self.refuses == Refuses::Failure {
      return Err(StreamError::from_message(REFUSED));
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.note("completed");
    Ok(())
  }
}

/// A running stream whose actors take their turns in [`Bench::settle`].
struct Bench {
  system: ActorSystem,
  materializer: StreamMaterializer,
  input: Arc<TestPublisher<i32>>,
  publisher: Arc<dyn Publisher<i32>>,
}

impl Bench {
  fn start() -> Self {
    let mut system = ActorSystem::with_setup("Fanout", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let input = TestPublisher::manual_probe();
    let sink = Sink::as_publisher(true).add_attributes(Attributes::input_buffer(1, 2).expect("sizes"));
    let publisher = Source::from_publisher(input.clone()).run_with(&sink, &materializer).expect("the stream runs");
    system.run_until_idle();
    Self { system, materializer, input, publisher }
  }

  fn subscribe(&mut self, refuses: Refuses) -> Arc<Reader> {
    let reader = Reader::new(refuses);
    self.publisher.subscribe(reader.clone()).expect("subscribe");
    self.system.run_until_idle();
    reader
  }

  fn request(&mut self, reader: &Reader, elements: i64) {
    reader.request(elements);
    self.system.run_until_idle();
  }

  fn give(&mut self, element: i32) {
    self.input.send_next(element);
    self.system.run_until_idle();
  }

  fn is_cancelled(&self) -> bool {
    self.input.receive_within(Duration::ZERO).contains(&PublisherEvent::CancelSubscription)
  }
}

/// `SubscriberManagement.scala:236-237`. The first subscription goes on.
#[test]
fn a_subscriber_that_subscribes_twice_is_told_and_keeps_its_first_subscription() {
  let mut bench = Bench::start();
  let reader = bench.subscribe(Refuses::Nothing);
  bench.publisher.subscribe(reader.clone()).expect("subscribe");
  bench.system.run_until_idle();
  let twice =
    "can not subscribe the same subscriber multiple times (see reactive-streams specification, rules 1.10 and 2.12)";
  assert_eq!(reader.signals(), ["subscribed", twice]);
  bench.request(&reader, 1);
  bench.give(1);
  assert_eq!(reader.signals(), ["subscribed", twice, "1"]);
}

/// `SubscriberManagement.scala:248-251`. It was the only subscriber, so the stream ends.
#[test]
fn a_subscriber_that_refuses_its_subscription_leaves() {
  let mut bench = Bench::start();
  let refusing = bench.subscribe(Refuses::Subscription);
  assert_eq!(refusing.signals(), ["subscribed"]);
  assert!(bench.is_cancelled());
  assert_eq!(bench.subscribe(Refuses::Nothing).signals(), ["subscribed", "shut down"]);
}

/// `SubscriberManagement.scala:178-199`. The failure leaves `onPush`, and `postStop` tells everyone.
#[test]
fn a_subscriber_that_refuses_a_pushed_element_stops_the_stage() {
  for refuses in [Refuses::Element, Refuses::Panicking] {
    let mut bench = Bench::start();
    let (refusing, other) = (bench.subscribe(refuses), bench.subscribe(Refuses::Nothing));
    bench.request(&other, 2);
    bench.request(&refusing, 2);
    bench.give(1);
    assert_eq!(refusing.signals(), ["subscribed", "1", "the stage stopped"]);
    assert_eq!(other.signals(), ["subscribed", "1", "the stage stopped"], "the newest subscriber is served first");
    assert!(bench.is_cancelled());
    assert_eq!(bench.subscribe(Refuses::Nothing).signals(), ["subscribed", "the stage stopped"]);
  }
}

/// `SubscriberManagement.scala:133-151`. It leaves first, so it gets no other signal.
#[test]
fn a_subscriber_that_refuses_a_buffered_element_leaves_and_stops_the_stage() {
  let mut bench = Bench::start();
  let (refusing, other) = (bench.subscribe(Refuses::Element), bench.subscribe(Refuses::Nothing));
  bench.request(&other, 1);
  bench.give(1);
  bench.request(&refusing, 1);
  assert_eq!(refusing.signals(), ["subscribed", "1"]);
  assert_eq!(other.signals(), ["subscribed", "1", "the stage stopped"]);
  assert!(bench.is_cancelled());
}

/// `SubscriberManagement.scala:133-151` behind the end of the upstream: the refusing subscriber completes.
#[test]
fn a_subscriber_that_refuses_an_element_behind_the_completion_completes() {
  let mut bench = Bench::start();
  let (refusing, other) = (bench.subscribe(Refuses::Element), bench.subscribe(Refuses::Nothing));
  bench.request(&other, 1);
  bench.give(1);
  bench.input.send_complete();
  bench.system.run_until_idle();
  bench.request(&refusing, 1);
  assert_eq!(refusing.signals(), ["subscribed", "1", "completed"]);
  assert_eq!(other.signals(), ["subscribed", "1", "completed"]);
}

/// `onUpstreamFailure` calls `abortDownstream` without a `finally` (`FanoutPublisherBridgeStage.scala:146-151`), whose
/// loop ends at the first subscriber that throws (`SubscriberManagement.scala:226-230`,
/// `ReactiveStreamsCompliance.scala:97-106`). `postStop` then does nothing (`FanoutPublisherBridgeStage.scala:153-154`).
#[test]
fn a_subscriber_that_refuses_the_failure_of_the_upstream_keeps_it_from_the_others() {
  let mut bench = Bench::start();
  let (other, refusing) = (bench.subscribe(Refuses::Nothing), bench.subscribe(Refuses::Failure));
  bench.input.send_error(StreamError::from_message("broken"));
  bench.system.run_until_idle();
  assert_eq!(refusing.signals(), ["subscribed", "broken"], "the newest subscriber is told first");
  assert_eq!(other.signals(), ["subscribed"]);
  assert!(bench.subscribe(Refuses::Nothing).signals().is_empty(), "the publisher has not shut down");
}

/// `postStop` shuts the publisher down in a `finally` (`FanoutPublisherBridgeStage.scala:153-158`).
#[test]
fn a_subscriber_that_refuses_the_stop_of_the_stage_does_not_keep_the_publisher_open() {
  let mut bench = Bench::start();
  let (stopping, refusing) = (bench.subscribe(Refuses::Element), bench.subscribe(Refuses::Failure));
  bench.request(&stopping, 1);
  bench.give(1);
  assert_eq!(refusing.signals(), ["subscribed", "the stage stopped"], "the newest subscriber is told first");
  assert_eq!(stopping.signals(), ["subscribed", "1"]);
  assert_eq!(bench.subscribe(Refuses::Nothing).signals(), ["subscribed", "the stage stopped"]);
}

/// `FanoutPublisherBridgeStage.scala:146-151`. The boundary in front of the stage fails it.
#[test]
fn a_shutdown_of_the_materializer_reaches_the_subscribers() {
  let mut bench = Bench::start();
  let reader = bench.subscribe(Refuses::Nothing);
  bench.materializer.shutdown();
  bench.system.run_until_idle();
  assert_eq!(reader.signals(), ["subscribed", "the system stopped"]);
  assert!(bench.is_cancelled());
  assert_eq!(bench.subscribe(Refuses::Nothing).signals(), ["subscribed", "the system stopped"]);
}

/// A subscription that its subscriber keeps does not keep the subscriber itself alive through the stage.
#[test]
fn a_stopped_stage_releases_its_subscribers() {
  let mut bench = Bench::start();
  let reader = bench.subscribe(Refuses::Nothing);
  bench.request(&reader, 1);
  bench.give(1);
  bench.input.send_complete();
  bench.system.run_until_idle();
  assert_eq!(reader.signals(), ["subscribed", "1", "completed"]);
  let released = Arc::downgrade(&reader);
  drop(reader);
  assert!(released.upgrade().is_none());
}
