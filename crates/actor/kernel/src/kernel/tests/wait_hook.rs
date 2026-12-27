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

//! The blocking waits of one thread, which a test takes over in the test host.

extern crate std;

use core::time::Duration;
use std::rc::Rc;

/// The blocking waits of one thread, as a test sees and steers them.
pub(crate) trait WaitHook {
  /// The thread reads the wait clock, which stands at `now`. Returns the
  /// reading that the thread gets.
  fn wait_time(&self, now: Duration) -> Duration;

  /// The thread is about to sleep on a wait signal for at most `max`. Returns
  /// how long it may sleep. The call may block.
  fn before_sleep(&self, max: Duration) -> Duration;
}

// `tools/kernel-test-host` defines the symbol. The kernel cannot name that crate
// (#1021), and links it as it links the execution host itself.
unsafe extern "Rust" {
  safe fn fraktor_kernel_test_host_with_waits(
    wait_time: Rc<dyn Fn(Duration) -> Duration>,
    before_sleep: Rc<dyn Fn(Duration) -> Duration>,
    body: &mut dyn FnMut(),
  );
}

/// Runs `body` with `hook` on the blocking waits of the calling thread.
pub(crate) fn with_wait_hook<R>(hook: Rc<dyn WaitHook>, body: impl FnOnce() -> R) -> R {
  let (clock, sleeper) = (Rc::clone(&hook), hook);
  let (mut body, mut result) = (Some(body), None);
  fraktor_kernel_test_host_with_waits(
    Rc::new(move |now| clock.wait_time(now)),
    Rc::new(move |max| sleeper.before_sleep(max)),
    &mut || result = body.take().map(|body| body()),
  );
  result.expect("the test host runs the body")
}
