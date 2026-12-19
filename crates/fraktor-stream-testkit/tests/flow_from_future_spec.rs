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

//! Single-subscriber cases from Pekko's FlowFromFutureSpec.scala.

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, error::StreamError, operators::lazy_future_unfold::FutureSource,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, TestPromise};

fn subscribe(promise: &TestPromise<i32>) -> LinearStreamProbe<(), i32> {
  let sender = promise.clone();
  let source = FutureSource::new(move || sender.future());
  LinearStreamProbe::from_source_stage(&source, vec![], &Attributes::none()).0
}

#[test]
fn already_successful_future_waits_for_demand() {
  let promise = TestPromise::new();
  promise.success(1);
  subscribe(&promise).expect_no_message().request_next(1).expect_complete();
}

#[test]
fn already_failed_future_preserves_the_failure() {
  let promise = TestPromise::new();
  let error = StreamError::from_message("failed");
  promise.failure(error.clone());
  assert!(subscribe(&promise).expect_error().same_instance(&error));
}

#[test]
fn requested_element_arrives_only_when_the_future_completes() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  probe.request(1).expect_no_message();
  promise.success(1);
  probe.expect_next(1).expect_complete().expect_no_message();
}

#[test]
fn resolved_element_waits_for_the_first_request() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  promise.success(1);
  probe.expect_no_message().request_next(1).expect_complete();
}

#[test]
fn failure_after_materialization_needs_no_request() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  let error = StreamError::from_message("late");
  promise.failure(error.clone());
  assert!(probe.expect_error().same_instance(&error));
}

#[test]
fn cancellation_discards_late_success() {
  let promise = TestPromise::new();
  let mut probe = subscribe(&promise);
  probe.request(1).cancel(None);
  promise.success(1);
  probe.expect_no_message();
}
