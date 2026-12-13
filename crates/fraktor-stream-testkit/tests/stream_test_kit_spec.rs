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

//! Stage 1 port of Pekko v2.0.0 `StreamTestKitSpec.scala` (`TestSink.Probe` core cases).

use fraktor_stream_kernel::kernel::{
  attributes::StreamAttributes, dsl::Source, error::StreamError, materializer::StreamMaterializer,
};
use fraktor_stream_testkit::testkit::TestSink;

#[test]
fn probe_to_strict_collects_all_elements() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  assert_eq!(probe.to_strict(), vec![1, 2, 3, 4]);
}

#[test]
#[should_panic(expected = "toStrict received OnError")]
fn probe_to_strict_with_failing_source_panics() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::<i32>::failed(StreamError::from_message("boom")).run_with(&TestSink::probe(), &mat);
  let _ = probe.to_strict();
}

#[test]
fn probe_to_strict_when_subscription_was_already_obtained() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3]).run_with(&TestSink::probe(), &mat);
  let _sub = probe.expect_subscription();
  assert_eq!(probe.to_strict(), vec![1, 2, 3]);
}

#[test]
fn probe_expect_next_or_error_with_right_element_and_error() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let err = StreamError::from_message("expected-err");
  let probe_elem = Source::single(1).run_with(&TestSink::probe(), &mat);
  probe_elem.request(1).expect_next_or_error(1, &err).expect_complete();

  let probe_err = Source::<i32>::failed(err.clone()).run_with(&TestSink::probe(), &mat);
  probe_err.request(1).expect_next_or_error(1, &err);
}

#[test]
fn probe_expect_error_returns_same_error_instance() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let err = StreamError::from_message("boom");
  let probe = Source::<i32>::failed(err.clone()).run_with(&TestSink::probe(), &mat);
  let actual = probe.request(1).expect_error();
  assert!(actual.same_instance(&err));
}

#[test]
fn probe_expect_next_or_complete_handles_element_and_completion() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::single(7).run_with(&TestSink::probe(), &mat);
  probe.request(2).expect_next_or_complete(7).expect_next_or_complete(99);
}

#[test]
fn probe_expect_next_pf_and_expect_next_n() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![10, 20, 30, 40]).run_with(&TestSink::probe(), &mat);
  let first = probe.request(4).expect_next_pf(|&n| (n == 10).then_some(n * 2));
  assert_eq!(first, 20);
  let rest = probe.expect_next_n(3);
  assert_eq!(rest, vec![20, 30, 40]);
  probe.expect_complete();
}
