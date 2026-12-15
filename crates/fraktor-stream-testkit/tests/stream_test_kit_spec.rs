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

use std::{
  env,
  panic::{self, AssertUnwindSafe},
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::StreamAttributes, boundary::Subscriber, dsl::Source, error::StreamError, materializer::StreamMaterializer,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

#[test]
fn probe_to_strict_collects_all_elements() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  assert_eq!(probe.to_strict(), vec![1, 2, 3, 4]);
}

#[test]
fn probe_to_strict_with_failing_source_panics() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe =
    Source::from_vec_then_fail(vec![1, 2], StreamError::from_message("boom")).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.to_strict();
  });
  assert!(message.starts_with("toStrict received OnError"), "{message}");
  assert!(message.contains("[1, 2]"), "{message}");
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

#[test]
fn probe_expect_next_or_error_fails_if_the_next_element_is_not_the_expected_one() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let err = StreamError::from_message("expected-err");
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(4).expect_next_or_error(100, &err);
  });
  assert!(message.contains("OnNext(1)"), "{message}");
}

#[test]
fn probe_expect_error_fails_if_no_error_signalled() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(1).expect_error();
  });
  assert!(message.contains("OnNext"), "{message}");
}

#[test]
fn probe_expect_complete_fails_if_error_signalled() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::<i32>::failed(StreamError::from_message("boom")).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(1).expect_complete();
  });
  assert!(message.contains("OnError"), "{message}");
}

#[test]
fn probe_expect_complete_fails_if_next_element_signalled() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(1).expect_complete();
  });
  assert!(message.contains("OnNext"), "{message}");
}

#[test]
fn probe_expect_next_pf_fails_with_wrong_element() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::single(1).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(1).expect_next_pf(|&n| (n == 2).then_some(()));
  });
  assert!(message.contains("message matching partial function"), "{message}");
}

#[test]
fn probe_expect_next_with_timeout_pf_fails_after_timeout_when_element_delayed() {
  let message = delayed_element_message(|probe, timeout| {
    probe.expect_next_with_timeout_pf(timeout, |&n| (n == 1).then_some(()));
  });
  assert!(message.contains("timeout"), "{message}");
}

#[test]
fn probe_expect_next_chaining_pf_passes_and_chains() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2]).run_with(&TestSink::probe(), &mat);
  probe.request(2).expect_next_chaining_pf(|&n| (n == 1).then_some(())).expect_next(2);
}

#[test]
fn probe_expect_next_chaining_pf_fails_with_wrong_element() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::single(1).run_with(&TestSink::probe(), &mat);
  let message = assertion_message(|| {
    probe.request(1).expect_next_chaining_pf(|&n| (n == 2).then_some(()));
  });
  assert!(message.contains("message matching partial function"), "{message}");
}

#[test]
fn probe_expect_next_chaining_pf_fails_after_timeout_when_element_delayed() {
  let message = delayed_element_message(|probe, timeout| {
    probe.expect_next_chaining_pf_within(timeout, |&n| (n == 1).then_some(()));
  });
  assert!(message.contains("timeout"), "{message}");
}

#[test]
fn probe_expect_next_elements_given_specific_elements_then_complete() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat);
  probe.request(4).expect_next_elements(vec![1, 2, 3, 4]).expect_complete();
}

fn assertion_message(check: impl FnOnce()) -> String {
  let payload = panic::catch_unwind(AssertUnwindSafe(check)).expect_err("the probe assertion must fail");
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned()))
    .unwrap_or_default()
}

/// Delivers the element after twice the expectation timeout. Pekko delays it with
/// `Source.tick(initialDelay, ...)`, so a thread plays that source here.
fn delayed_element_message(expect: impl FnOnce(&TestSubscriber<i32>, Duration)) -> String {
  let timeout = dilated(Duration::from_millis(100));
  let probe = TestSubscriber::<i32>::probe();
  let late = probe.clone();
  let feeder = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(200)));
    late.on_next(1);
  });
  let message = assertion_message(|| expect(&probe, timeout));
  feeder.join().expect("the delayed element feeder");
  message
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
