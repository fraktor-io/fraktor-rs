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

//! Rust alternative tests for Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`)
//! `stream-typed/src/test/java/org/apache/pekko/stream/typed/javadsl/CustomGuardianAndMaterializerTest.java` (#257).

extern crate fraktor_actor;

use std::{
  convert::Infallible,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  materializer::{StreamMaterializer, SystemMaterializer},
};
use fraktor_stream_testkit::testkit::TestSink;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run_single_head(value: &'static str, mat: &StreamMaterializer) -> String {
  let probe = Source::single(value.to_owned()).run_with(&TestSink::probe(), mat).expect("the stream runs");
  let system = mat.supervisor().expect("stream supervisor").system();
  system.run_until_idle();
  probe.request(1);
  system.run_until_idle();
  let item = probe.expect_next_n(1).into_iter().next().expect("single element");
  probe.expect_complete();
  item
}

struct AbruptNotifySubscriber {
  target: ActorRef<bool>,
}

impl Subscriber<String> for AbruptNotifySubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, _element: String) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.target.tell(error.downcast_ref::<AbruptTerminationError>().is_some());
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

// CustomGuardianAndMaterializerTest.java:43-48 — useSystemWideMaterialiser
#[test]
fn custom_guardian_use_system_wide_materialiser() {
  let mut kit = ActorTestKit::new("CustomGuardianSystemWide");
  let result = run_single_head("hello", SystemMaterializer::get(kit.system()).materializer());
  assert_eq!(result, "hello");
  kit.shutdown_test_kit();
}

// CustomGuardianAndMaterializerTest.java:50-57 — createCustomSystemLevelMaterialiser
#[test]
fn custom_guardian_create_custom_system_level_materialiser() {
  let mut kit = ActorTestKit::new("CustomGuardianCustomSystemLevel");
  let materializer = TypedMaterializer::from_system(kit.system()).expect("custom system materializer");
  let result = run_single_head("hello", materializer.stream_materializer());
  assert_eq!(result, "hello");
  kit.shutdown_test_kit();
}

// CustomGuardianAndMaterializerTest.java:59-85 — createCustomActorLevelMaterializer
#[test]
fn custom_guardian_create_custom_actor_level_materializer() {
  let mut kit = ActorTestKit::new("CustomGuardianActorLevel");
  let probe = kit.create_test_probe::<bool>();
  let probe_ref = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let materializer = TypedMaterializer::from_context(context).expect("actor-level materializer");
    let boundary = ActorOutputBoundary::<String>::new();
    let subscriber = Arc::new(AbruptNotifySubscriber { target: probe_ref.clone() });
    Source::from_publisher(boundary)
      .run_with(&Sink::from_subscriber(subscriber), materializer.stream_materializer())
      .expect("materialized");

    Behaviors::receive_message(|msg: String| if msg == "stop" { Behaviors::stopped() } else { Behaviors::same() })
  }));

  actor.tell("stop".to_owned());
  probe.expect_message_within(Duration::from_secs(3), true);
  kit.shutdown_test_kit();
}

struct PanickingOnErrorSubscriber;

impl Subscriber<String> for PanickingOnErrorSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, _element: String) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    panic!("subscriber on_error panic during shutdown");
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

// Regression for #387 / #497 / #512: `shutdown` enqueues `PoisonPill` to the lifecycle child before
// invoking `StreamMaterializer::shutdown` callbacks, so a panicking `on_error` still stops the child.
// The panic is discarded as Pekko's `tryAbort` discards a throwing abort
// (`ActorGraphInterpreter.scala:906-909`): the other stream is still aborted and `shutdown` returns.
#[test]
fn shutdown_stops_lifecycle_child_even_when_subscriber_on_error_panics() {
  let mut kit = ActorTestKit::new("CustomGuardianShutdownPanicStopsChild");
  let child_probe = kit.create_test_probe::<ActorRef<Infallible>>();
  let child_ref = child_probe.actor_ref().clone();
  let abrupt_probe = kit.create_test_probe::<bool>();
  let abrupt_ref = abrupt_probe.actor_ref().clone();
  let mat_slot: Arc<Mutex<Option<TypedMaterializer>>> = Arc::new(Mutex::new(None));
  let mat_store = mat_slot.clone();

  let _actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let mat = TypedMaterializer::from_context(context).expect("actor-level materializer");
    let panicking = Arc::new(PanickingOnErrorSubscriber);
    Source::from_publisher(ActorOutputBoundary::<String>::new())
      .run_with(&Sink::from_subscriber(panicking), mat.stream_materializer())
      .expect("materialized");
    let notifying = Arc::new(AbruptNotifySubscriber { target: abrupt_ref.clone() });
    Source::from_publisher(ActorOutputBoundary::<String>::new())
      .run_with(&Sink::from_subscriber(notifying), mat.stream_materializer())
      .expect("materialized");
    *mat_store.lock().expect("mat_store lock") = Some(mat);
    let mut children = context.children();
    assert_eq!(children.len(), 1, "the lifecycle actor is the only child");
    child_ref.tell(children.remove(0));
    Behaviors::receive_message(|_msg: String| Behaviors::same())
  }));

  let lifecycle_child = child_probe.receive_message_within(Duration::from_secs(3));
  let mat = mat_slot.lock().expect("mat_slot lock").clone().expect("bound materializer");

  let shutdown_result = catch_unwind(AssertUnwindSafe(|| {
    mat.shutdown();
  }));
  assert!(shutdown_result.is_ok(), "a panicking on_error must not unwind out of shutdown");
  assert!(mat.is_shutdown());
  abrupt_probe.expect_message_within(Duration::from_secs(3), true);
  child_probe.expect_terminated_within(&lifecycle_child, Duration::from_secs(3));

  kit.shutdown_test_kit();
}
