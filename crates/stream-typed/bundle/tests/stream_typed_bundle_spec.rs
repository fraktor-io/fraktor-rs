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

//! Streams on the materializers of `StreamTypedBundle`, on running typed actors (#3426).

extern crate fraktor_actor;

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_typed_kernel::{behavior::Behaviors, context::ActorContext};
use fraktor_stream_kernel::kernel::{
  boundary::ActorOutputBoundary,
  dsl::{Sink, Source},
  error::AbruptTerminationError,
  materializer::{StreamMaterializer, SystemMaterializerError},
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const TIMEOUT: Duration = Duration::from_secs(3);

fn run_to_the_end(elements: Vec<u32>, materializer: &StreamMaterializer) -> Vec<u32> {
  let count = elements.len();
  let probe = Source::from_vec(elements).run_with(&TestSink::probe(), materializer).expect("the stream runs");
  let system = materializer.supervisor().expect("stream supervisor").system();
  system.run_until_idle();
  probe.request(i64::try_from(count).expect("a small count") + 1);
  system.run_until_idle();
  let received = probe.expect_next_n(count);
  probe.expect_complete();
  received
}

#[test]
fn a_system_materializer_runs_streams_until_the_system_terminates() {
  let mut kit = ActorTestKit::new("StreamTypedBundleSystem");
  let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("system materializer");
  for length in [1, 2, 17] {
    let elements: Vec<u32> = (0..length).collect();
    assert_eq!(run_to_the_end(elements.clone(), materializer.stream_materializer()), elements);
  }

  kit.shutdown_test_kit();

  assert!(materializer.is_shutdown());
  let error = StreamTypedBundle::system_materializer(kit.system()).err().expect("the system has terminated");
  assert!(matches!(error, SystemMaterializerError::Supervisor(ActorCreationError::Spawn(_))), "{error:?}");
}

#[test]
fn an_actor_materializer_aborts_its_streams_when_the_actor_stops() {
  let mut kit = ActorTestKit::new("StreamTypedBundleActor");
  for streams in [1, 2, 5] {
    let ready = kit.create_test_probe::<()>();
    let ready_ref = ready.actor_ref().clone();
    let slot: Arc<Mutex<Option<TypedMaterializer>>> = Arc::new(Mutex::new(None));
    let created = slot.clone();
    let subscribers: Vec<_> = (0..streams).map(|_| TestSubscriber::<u32>::probe()).collect();
    let endless = subscribers.clone();
    let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
      let materializer = StreamTypedBundle::actor_materializer(context).expect("actor materializer");
      for subscriber in &endless {
        Source::from_publisher(ActorOutputBoundary::<u32>::new())
          .run_with(&Sink::from_subscriber(subscriber.clone()), materializer.stream_materializer())
          .expect("the stream runs");
      }
      *created.lock().expect("slot") = Some(materializer);
      ready_ref.tell(());
      Behaviors::receive_message(|()| Behaviors::stopped())
    }));
    ready.expect_message_within(TIMEOUT, ());
    let materializer = slot.lock().expect("slot").clone().expect("the actor created it");
    for subscriber in &subscribers {
      subscriber.expect_subscription();
    }
    assert!(!materializer.is_shutdown());

    actor.tell(());
    ready.expect_terminated_within(&actor, TIMEOUT);

    for subscriber in &subscribers {
      assert!(subscriber.expect_error().downcast_ref::<AbruptTerminationError>().is_some());
    }
    assert!(materializer.is_shutdown());
  }
  kit.shutdown_test_kit();
}
