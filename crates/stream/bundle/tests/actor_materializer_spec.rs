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

//! Port of `stream-tests/.../ActorMaterializerSpec.scala` (#1888).

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::ActorOutputBoundary,
  dsl::Source,
  error::AbruptTerminationError,
  materializer::StreamMaterializer,
  stage::StageLogic,
  traversal::{MatValue, Traversal, TraversalBuilder},
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSink};

use std::sync::Arc;

use crate::support::started_system;

#[test]
fn report_correctly_if_it_has_been_shut_down_from_the_side() {
  let mat = StreamMaterializer::defaults();
  assert!(!mat.is_shutdown());
  mat.shutdown();
  assert!(mat.is_shutdown());
}

#[test]
fn reject_materialization_after_shutdown() {
  let (_system, mat) = started_system("ActorMaterializerSpec");
  mat.shutdown();
  let err = mat.materialize_traversal(&Traversal::empty()).unwrap_err();
  assert!(err.to_string().contains("shut down"));
}

#[test]
fn reject_materialization_when_shut_down_during_materialization() {
  let (_system, mat) = started_system("ActorMaterializerSpec");
  let mat = Arc::new(mat);
  let mat_clone = mat.clone();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, move |ins, outs, _| {
    mat_clone.shutdown();
    Ok((StageLogic::new(ins, outs), MatValue::not_used()))
  });
  b.complete().unwrap();
  let err = mat.materialize_traversal(&b.build_traversal().unwrap()).unwrap_err();
  assert!(err.to_string().contains("shut down"));
}

#[test]
fn shutdown_aborts_active_stream_boundary_and_rejects_new_sources() {
  let custom = StreamAttributes::defaults()
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Warn)
    .with_subscription_timeout_millis(123);
  let mat = StreamMaterializer::new(custom);
  let derived = mat.with_attributes(Attributes::name("named"));
  assert_eq!(derived.attributes().subscription_timeout_mode(), SubscriptionTimeoutMode::Warn);
  assert_eq!(derived.attributes().subscription_timeout_millis(), 123);

  let probe = Source::single(42).run_with(&TestSink::probe(), &mat);
  probe.expect_subscription();
  let ext_boundary = ActorOutputBoundary::new();
  ext_boundary.offer_upstream(77);
  let ext_probe = Source::from_publisher(ext_boundary).run_with(&TestSink::probe(), &mat);
  ext_probe.expect_subscription();
  assert_eq!(mat.retained_count(), 2);

  mat.shutdown();
  assert!(mat.is_shutdown());
  assert_eq!(mat.retained_count(), 0);
  match probe.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError"),
  }
  match ext_probe.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError for from_publisher"),
  }

  let late_probe = Source::single(99).run_with(&TestSink::probe(), &mat);
  late_probe.expect_subscription();
  assert_eq!(mat.retained_count(), 0);
  match late_probe.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.to_string().contains("shut down")),
    | _ => panic!("expected shutdown error for post-shutdown source"),
  }
}
