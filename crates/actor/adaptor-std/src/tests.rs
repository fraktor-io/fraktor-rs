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

use core::time::Duration;
use std::env;
use std::process::Command;

use fraktor_actor_port::{ExecutionFailure, RejectedExecution};

mod bombs_test;

pub(crate) use bombs_test::in_a_child_process;

pub(crate) fn dilated(duration: Duration) -> Duration {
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

/// The refusal inside `failure`, which has the task that came back.
pub(crate) fn handed_back(failure: ExecutionFailure) -> RejectedExecution {
  match failure {
    | ExecutionFailure::Rejected(refused) => refused,
    | ExecutionFailure::NoThread(refused) => panic!("the executor keeps the task: {refused}"),
  }
}

/// Runs the test with the path `test` again in a process that starts no thread,
/// because it asks for stacks that no operating system gives. There the test runs
/// on the main thread: the test harness does that when the system refuses a thread
/// with `WouldBlock`, as Unix systems do. Returns whether this is that process.
pub(crate) fn in_a_process_without_threads(test: &str) -> bool {
  const CHILD: &str = "FRAKTOR_TEST_WITHOUT_THREADS";
  if env::var_os(CHILD).is_some() {
    return true;
  }
  let child = Command::new(env::current_exe().unwrap())
    .env(CHILD, "1")
    .env("RUST_MIN_STACK", (usize::MAX / 2).to_string())
    .args(["--exact", test, "--test-threads=1", "--nocapture"])
    .output()
    .unwrap();
  let (stdout, stderr) = (String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
  assert!(child.status.success() && stdout.contains("1 passed"), "stdout:\n{stdout}\nstderr:\n{stderr}");
  false
}
