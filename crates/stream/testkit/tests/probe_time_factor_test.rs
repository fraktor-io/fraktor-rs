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

//! The waits of [`TestPublisher`] and [`TestSubscriber`] scale with `FRAKTOR_TEST_TIME_FACTOR` inside
//! the probe, as `remainingOrDilated` does (`TestKit.scala:252`, `TestKit.scala:275-280`).
//!
//! The factor comes from the environment, which all tests of a process share. So a child process
//! runs the assertions with a factor of its own.

use std::{
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command,
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

const FACTOR: &str = "1.5";
const CHILD: &str = "probe_time_factor_test::child_waits_are_dilated";

/// How long `call` took to fail, and its message.
fn timed_out(call: impl FnOnce()) -> (Duration, String) {
  let start = Instant::now();
  let payload = catch_unwind(AssertUnwindSafe(call)).expect_err("no event can arrive");
  (start.elapsed(), payload.downcast_ref::<String>().expect("a timeout has a message").clone())
}

fn assert_waits(name: &str, expected: Duration, call: impl FnOnce()) {
  let (waited, message) = timed_out(call);
  assert!(message.starts_with(&format!("timeout ({expected:?})")), "{name}: {message}");
  assert!(waited >= expected, "{name} gave up after {waited:?}");
}

#[test]
fn probe_waits_follow_the_time_factor() {
  let output = Command::new(env::current_exe().expect("the path of this test"))
    .args(["--exact", CHILD, "--ignored"])
    .env("FRAKTOR_TEST_TIME_FACTOR", FACTOR)
    .output()
    .expect("run the child");
  let report = String::from_utf8_lossy(&output.stdout);
  assert!(output.status.success() && report.contains("1 passed"), "{report}");
}

#[test]
#[ignore = "probe_waits_follow_the_time_factor runs it in a process with a time factor"]
fn child_waits_are_dilated() {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").map_or(1.0, |factor| factor.parse::<f64>().expect("a factor"));
  let short = Duration::from_millis(100);
  let (short_wait, default_wait) = (short.mul_f64(factor), Duration::from_secs(3).mul_f64(factor));
  let publisher = || TestPublisher::<i32>::manual_probe();
  let subscriber = || TestSubscriber::<i32>::manual_probe();
  thread::scope(|scope| {
    scope.spawn(|| assert_waits("expect_event_pf", default_wait, || publisher().expect_event_pf(|_| Some(()))));
    scope.spawn(|| {
      assert_waits("expect_request", default_wait, || {
        publisher().expect_request();
      });
    });
    scope.spawn(|| {
      assert_waits("expect_event", default_wait, || {
        subscriber().expect_event();
      });
    });
    scope.spawn(|| assert_waits("expect_next_pf", default_wait, || subscriber().expect_next_pf(|_| Some(()))));
    scope.spawn(|| {
      assert_waits("expect_event_within", short_wait, || {
        subscriber().expect_event_within(short);
      });
    });
    scope.spawn(|| {
      assert_waits("expect_next_with_timeout_pf", short_wait, || {
        subscriber().expect_next_with_timeout_pf(short, |_| Some(()));
      });
    });
    scope.spawn(|| {
      assert_waits("expect_next_chaining_with_timeout_pf", short_wait, || {
        subscriber().expect_next_chaining_with_timeout_pf(short, |_| Some(()));
      });
    });
    // The time that is left until the deadline of `to_strict` is a little less than `at_most`, so its
    // wait is a little less than the dilated one.
    scope.spawn(|| {
      let (waited, message) = timed_out(|| {
        subscriber().to_strict(short);
      });
      assert!(message.starts_with("timeout ("), "to_strict: {message}");
      assert!(waited >= short_wait.mul_f64(0.9), "to_strict gave up after {waited:?}");
    });
  });
}
