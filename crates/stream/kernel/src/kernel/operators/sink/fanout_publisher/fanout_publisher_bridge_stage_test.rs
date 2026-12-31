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

//! The bare stage, without the asynchronous boundary that `Sink::as_publisher(true)` puts in front of it.

use std::sync::{Mutex, MutexGuard};

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use super::FanoutPublisherBridgeStage;
use crate::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  sync::Arc,
  tests::QueueBoundary,
};

#[derive(Debug)]
enum Signal {
  Subscribed,
  Failed(StreamError),
}

/// `TestSubscriber.manualProbe`.
#[derive(Default)]
struct Probe(Mutex<Vec<Signal>>);

impl Probe {
  fn signals(&self) -> MutexGuard<'_, Vec<Signal>> {
    self.0.lock().unwrap()
  }

  /// `expectSubscriptionAndError() shouldBe an[AbruptStageTerminationException]`, and nothing else came.
  #[track_caller]
  fn expect_subscription_and_abrupt_termination(&self) {
    let signals = self.signals();
    let [Signal::Subscribed, Signal::Failed(error)] = signals.as_slice() else {
      panic!("expected a subscription and a failure, got {signals:?}");
    };
    assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "unexpected error: {error:?}");
  }
}

impl Subscriber<i32> for Probe {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.signals().push(Signal::Subscribed);
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    panic!("nobody sent {element}")
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.signals().push(Signal::Failed(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    panic!("nobody completed the stream")
  }
}

// FanoutPublisherBridgeStage must: fail active and late subscribers on abrupt materializer shutdown
// `FanoutPublisherBehaviorSpec.scala:269-282`
#[test]
fn fail_active_and_late_subscribers_on_abrupt_materializer_shutdown() {
  let mut system = ActorSystem::new("BareFanoutStage", Arc::new(QueueBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  system.run_until_idle();
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let sink: Sink<i32, Arc<dyn Publisher<i32>>> = Sink::from_stage(FanoutPublisherBridgeStage::new());
  let publisher = Source::maybe().run_with(&sink, &materializer).expect("the stream runs");
  let subscriber = Arc::new(Probe::default());

  publisher.subscribe(subscriber.clone()).expect("subscribe");
  system.run_until_idle();
  assert!(matches!(subscriber.signals().as_slice(), [Signal::Subscribed]));
  materializer.shutdown();
  system.run_until_idle();

  subscriber.expect_subscription_and_abrupt_termination();
  let late_subscriber = Arc::new(Probe::default());
  publisher.subscribe(late_subscriber.clone()).expect("subscribe");
  late_subscriber.expect_subscription_and_abrupt_termination();
}
