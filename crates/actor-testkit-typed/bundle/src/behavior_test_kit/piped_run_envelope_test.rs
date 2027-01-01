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

//! Unit tests for the result that a poll of a piped future hands out (#4009).

use std::{
  any::Any,
  env,
  future::pending,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_typed_kernel::context::PipedAdaptation;

use super::PipedRunEnvelope;
use crate::behavior_test_kit::stubbed::StubbedPipe;

const IN_CHILD: &str = "FRAKTOR_PIPED_RUN_ENVELOPE_DROP_CHILD";

/// Whether the drops of the values panic. They do so only during the call under test.
static ARMED: AtomicBool = AtomicBool::new(false);

/// Runs `body` in a child process of this binary, as a second panic during an unwind aborts the process.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let module = module_path!().split_once("::").expect("a module of the test crate").1;
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Runs `call`, in which the drop of each value panics, and returns the message that it fails with.
fn failure_of(call: impl FnOnce()) -> String {
  ARMED.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(false, Ordering::SeqCst);
  *outcome.expect_err("the call fails").downcast::<String>().expect("the message of an assertion")
}

/// A value of the user.
struct Held;

impl Drop for Held {
  fn drop(&mut self) {
    assert!(!ARMED.load(Ordering::SeqCst), "the drop of a value panics (expected)");
  }
}

/// Pekko leaves the function and the result that it has to adapt to the garbage collector
/// (`BehaviorTestKitImpl.scala:215-239`).
#[test]
fn a_ready_adaptation_does_not_end_the_process_of_a_failing_assertion() {
  in_a_child_process("a_ready_adaptation_does_not_end_the_process_of_a_failing_assertion", || {
    let held = Held;
    let adapt: PipedAdaptation<Box<dyn Any + Send>> = Box::new(move || Box::new(held));
    let pipe = Arc::new(StubbedPipe::new(Box::pin(pending())));
    let envelope = PipedRunEnvelope::new(Box::new(|| {}), pipe, Arc::new(Mutex::new(Some(adapt))));
    let failure = failure_of(|| {
      let polled = envelope.poll();
      panic!("the assertion after a poll that is ready: {}", polled.is_some());
    });
    assert_eq!(failure, "the assertion after a poll that is ready: true");
  });
}
