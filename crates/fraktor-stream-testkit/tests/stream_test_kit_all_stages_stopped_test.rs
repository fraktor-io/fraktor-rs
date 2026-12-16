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

//! Tests of `StreamTestKit::assert_all_stages_stopped`, the check that `StreamSpec`
//! (`StreamSpec.scala:46-73`) runs after every test.

use std::{
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{attributes::StreamAttributes, dsl::Source, materializer::StreamMaterializer};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink};

#[test]
fn accepts_the_maximum_timeout_on_an_empty_materializer() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::MAX, || ());
}

#[test]
fn returns_the_block_result_when_every_stream_has_stopped() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let element = StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = Source::single(7).run_with(&TestSink::probe(), &mat);
    let element = probe.request(1).expect_next_pf(|&n| Some(n));
    probe.expect_complete();
    element
  });
  assert_eq!(element, 7);
}

#[test]
fn waits_for_a_stream_that_stops_after_the_block() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let upstream = TestPublisher::<i32>::probe();
  let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat);
  let delay = dilated(Duration::from_millis(50));
  let completer = StreamTestKit::assert_all_stages_stopped(&mat, || {
    probe.request(1);
    thread::spawn(move || {
      thread::sleep(delay);
      upstream.send_complete();
    })
  });
  completer.join().expect("completer thread must not panic");
  probe.expect_complete();
}

/// Negative control: a stream left running fails the assertion.
#[test]
fn fails_when_a_stream_is_still_running() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let upstream = TestPublisher::<i32>::probe();
  let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat);
  let failure = catch_unwind(AssertUnwindSafe(|| {
    StreamTestKit::assert_all_stages_stopped_within(&mat, Duration::from_millis(50), || {
      probe.request(1);
    });
  }));
  let message = failure.expect_err("a running stream must fail the assertion");
  let message = message.downcast_ref::<String>().cloned().unwrap_or_default();
  assert!(message.contains("expected no running streams"), "{message}");
  upstream.send_complete();
  probe.expect_complete();
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
