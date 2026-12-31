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

//! Port of Pekko v2.0.0 `StreamTestKitSpec.scala` (22 cases, "A TestSink Probe").

use std::{
  any::Any,
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{dsl::Source, error::StreamError};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink, TestSubscriber};

use super::stream_system::StreamSystem;

/// `remainingOrDefault` of the upstream `PekkoSpec` (3 seconds, dilated).
fn remaining_or_default() -> Duration {
  dilated(Duration::from_secs(3))
}

fn materializer() -> StreamSystem {
  StreamSystem::start()
}

/// Upstream `val ex = new Exception("Boom!")` (`StreamTestKitSpec.scala:28`).
fn ex() -> StreamError {
  StreamError::from_message("Boom!")
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
  if let Some(message) = payload.downcast_ref::<String>() {
    return message.clone();
  }
  if let Some(message) = payload.downcast_ref::<&'static str>() {
    return (*message).to_owned();
  }
  panic!("panic payload is not a string message");
}

fn assertion_message(f: impl FnOnce()) -> String {
  match catch_unwind(AssertUnwindSafe(f)) {
    | Ok(()) => panic!("expected an assertion failure"),
    | Err(payload) => panic_message(payload),
  }
}

/// `StreamTestKitSpec.scala:32-34`.
#[test]
fn to_strict() {
  let mat = materializer();
  let probe = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  assert_eq!(probe.to_strict(remaining_or_default()), vec![1, 2, 3, 4]);
}

/// `StreamTestKitSpec.scala:36-65`. The upstream iterator throws `ex` on its third pull, so the
/// stream emits 1 and 2 and then fails with `ex`.
#[test]
fn to_strict_with_failing_source() {
  let mat = materializer();
  let error = ex();
  let payload = catch_unwind(AssertUnwindSafe(|| {
    let probe = Source::from_vec_then_fail(vec![1, 2], error.clone())
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs");
    probe.to_strict(remaining_or_default())
  }))
  .expect_err("to_strict must report the stream failure");
  let (message, cause) = payload.downcast_ref::<(String, StreamError)>().expect("expected the original stream error");
  assert!(cause.same_instance(&error));
  assert!(message.starts_with("toStrict received OnError"), "{message}");
  assert!(message.contains("[1, 2]"), "{message}");
  assert!(message.contains(&error.to_string()), "{message}");
}

#[test]
fn to_strict_uses_the_remaining_budget_for_a_missing_subscription() {
  let probe = TestSubscriber::<i32>::probe();
  let message = assertion_message(|| {
    let _collected = probe.to_strict(Duration::ZERO);
  });
  assert!(message.starts_with("timeout (0ns)"), "{message}");
}

/// `StreamTestKitSpec.scala:67-71`.
#[test]
fn to_strict_when_subscription_was_already_obtained() {
  let mat = materializer();
  let p = Source::from_vec(vec![1, 2, 3, 4]).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  let _subscription = p.expect_subscription();
  assert_eq!(p.to_strict(remaining_or_default()), vec![1, 2, 3, 4]);
}

/// `StreamTestKitSpec.scala:73-75`.
#[test]
fn expect_next_or_error_with_right_element() {
  let mat = materializer();
  Source::from_vec(vec![1, 2, 3, 4])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_or_error(1, &ex());
}

/// `StreamTestKitSpec.scala:77-79`.
#[test]
fn expect_next_or_error_with_right_exception() {
  let mat = materializer();
  let error = ex();
  Source::<i32>::failed(error.clone())
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_or_error(1, &error);
}

/// `StreamTestKitSpec.scala:81-85`.
#[test]
fn expect_next_or_error_fail_if_the_next_element_is_not_the_expected_one() {
  let mat = materializer();
  let message = assertion_message(|| {
    Source::from_vec(vec![1, 2, 3, 4])
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(4)
      .expect_next_or_error(100, &ex());
  });
  assert!(message.contains("OnNext(1)"), "{message}");
}

/// `StreamTestKitSpec.scala:87-89`.
#[test]
fn expect_error() {
  let mat = materializer();
  let error = ex();
  let actual = Source::<i32>::failed(error.clone())
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(1)
    .expect_error();
  assert!(actual.same_instance(&error));
}

/// `StreamTestKitSpec.scala:91-95`.
#[test]
fn expect_error_fail_if_no_error_signalled() {
  let mat = materializer();
  let message = assertion_message(|| {
    let _error = Source::from_vec(vec![1, 2, 3, 4])
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(1)
      .expect_error();
  });
  assert!(message.contains("OnNext"), "{message}");
}

/// `StreamTestKitSpec.scala:97-101`.
#[test]
fn expect_complete_should_fail_if_error_signalled() {
  let mat = materializer();
  let message = assertion_message(|| {
    Source::<i32>::failed(ex())
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(1)
      .expect_complete();
  });
  assert!(message.contains("OnError"), "{message}");
}

/// `StreamTestKitSpec.scala:103-107`.
#[test]
fn expect_complete_should_fail_if_next_element_signalled() {
  let mat = materializer();
  let message = assertion_message(|| {
    Source::from_vec(vec![1, 2, 3, 4])
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(1)
      .expect_complete();
  });
  assert!(message.contains("OnNext"), "{message}");
}

/// `StreamTestKitSpec.scala:109-111`.
#[test]
fn expect_next_or_complete_with_right_element() {
  let mat = materializer();
  Source::from_vec(vec![1, 2, 3, 4])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_or_complete(1);
}

/// `StreamTestKitSpec.scala:113-115`.
#[test]
fn expect_next_or_complete_with_completion() {
  let mat = materializer();
  Source::single(1)
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_or_complete(1)
    .expect_next_or_complete(1337);
}

/// `StreamTestKitSpec.scala:117-122`.
#[test]
fn expect_next_pf_should_pass_with_right_element() {
  let mat = materializer();
  let result =
    Source::single(1).run_with(&TestSink::probe(), &mat).expect("the stream runs").request(1).expect_next_pf(|&n| {
      match n {
        | 1 => Some("success"),
        | _ => None,
      }
    });
  assert_eq!(result, "success");
}

/// `StreamTestKitSpec.scala:124-130`.
#[test]
fn expect_next_pf_should_fail_with_wrong_element() {
  let mat = materializer();
  let message = assertion_message(|| {
    Source::single(1)
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(1)
      .expect_next_pf(|&n| (n == 2).then_some(()));
  });
  assert!(message.contains("message matching partial function"), "{message}");
}

/// `StreamTestKitSpec.scala:132-150`. The publisher holds the tick until the expectation times out.
#[test]
fn expect_next_with_timeout_pf_should_fail_after_timeout_when_element_delayed() {
  let mat = materializer();
  let timeout = Duration::from_millis(100);
  let upstream = TestPublisher::<i32>::probe();
  let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  let message = assertion_message(|| {
    probe.request(1).expect_next_with_timeout_pf(timeout, |&n| (n == 1).then_some(()));
  });
  assert!(message.contains("timeout"), "{message}");
  upstream.send_next(1);
  probe.expect_next(1);
  upstream.send_complete();
  probe.expect_complete();
}

/// `StreamTestKitSpec.scala:152-156`.
#[test]
fn expect_next_chaining_pf_should_pass_with_right_element() {
  let mat = materializer();
  Source::single(1)
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(1)
    .expect_next_chaining_pf(|&n| (n == 1).then_some(()));
}

/// `StreamTestKitSpec.scala:158-166`.
#[test]
fn expect_next_chaining_pf_should_allow_to_chain_test_methods() {
  let mat = materializer();
  Source::from_vec(vec![1, 2])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(2)
    .expect_next_chaining_pf(|&n| (n == 1).then_some(()))
    .expect_next(2);
}

/// `StreamTestKitSpec.scala:168-174`.
#[test]
fn expect_next_chaining_pf_should_fail_with_wrong_element() {
  let mat = materializer();
  let message = assertion_message(|| {
    Source::single(1)
      .run_with(&TestSink::probe(), &mat)
      .expect("the stream runs")
      .request(1)
      .expect_next_chaining_pf(|&n| (n == 2).then_some(()));
  });
  assert!(message.contains("message matching partial function"), "{message}");
}

/// `StreamTestKitSpec.scala:176-193`. The publisher holds the tick until the expectation times out.
#[test]
fn expect_next_chaining_pf_should_fail_after_timeout_when_element_delayed() {
  let mat = materializer();
  let timeout = Duration::from_millis(100);
  let upstream = TestPublisher::<i32>::probe();
  let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  let message = assertion_message(|| {
    probe.request(1).expect_next_chaining_with_timeout_pf(timeout, |&n| (n == 1).then_some(()));
  });
  assert!(message.contains("timeout"), "{message}");
  upstream.send_next(1);
  probe.expect_next(1);
  upstream.send_complete();
  probe.expect_complete();
}

/// `StreamTestKitSpec.scala:195-197`.
#[test]
fn expect_next_n_given_a_number_of_elements() {
  let mat = materializer();
  let elements = Source::from_vec(vec![1, 2, 3, 4])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_n(4);
  assert_eq!(elements, vec![1, 2, 3, 4]);
}

/// `StreamTestKitSpec.scala:199-201`. The upstream body is identical to the previous case.
#[test]
fn expect_next_n_given_specific_elements() {
  let mat = materializer();
  let elements = Source::from_vec(vec![1, 2, 3, 4])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_n(4);
  assert_eq!(elements, vec![1, 2, 3, 4]);
}

/// `StreamTestKitSpec.scala:203-208`. The Java `List` overload maps to the element-sequence
/// overload, the only collection form in the Rust DSL.
#[test]
fn expect_next_n_given_specific_elements_for_java_list() {
  let mat = materializer();
  Source::from_vec(vec![1, 2, 3, 4])
    .run_with(&TestSink::probe(), &mat)
    .expect("the stream runs")
    .request(4)
    .expect_next_n_elements(vec![1, 2, 3, 4])
    .expect_complete();
}

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR` (`Duration.dilated`), which is 1.0 when it is unset.
///
/// Panics when the variable is not a finite positive number, like the setting that it stands in for
/// (`TestKitExtension.scala:35-37`).
pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var_os("FRAKTOR_TEST_TIME_FACTOR").map_or(1.0, |value| {
    let factor = value.to_str().and_then(|text| text.trim().parse::<f64>().ok());
    factor
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .unwrap_or_else(|| panic!("FRAKTOR_TEST_TIME_FACTOR must be a finite positive number, was {value:?}"))
  });
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
