// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs a scenario that may never return on its own thread, so that a test
//! fails in time instead of stopping the test run.

extern crate std;

use core::time::Duration;
use std::{
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::mpsc,
  thread,
};

/// Runs `scenario` on its own thread, and fails when it panics or does not
/// finish within `limit`. A scenario that never returns keeps its thread;
/// the test process ends it when the run ends.
pub(crate) fn finishes_within(limit: Duration, what: &str, scenario: impl FnOnce() + Send + 'static) {
  let (done, finished) = mpsc::sync_channel(1);
  thread::spawn(move || {
    drop(done.send(catch_unwind(AssertUnwindSafe(scenario))));
  });
  match finished.recv_timeout(limit) {
    | Ok(Ok(())) => {},
    | Ok(Err(panic)) => resume_unwind(panic),
    | Err(_) => panic!("{what} did not return within {limit:?}"),
  }
}
