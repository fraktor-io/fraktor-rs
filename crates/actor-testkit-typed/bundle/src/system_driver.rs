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

//! Delivers the messages of a system on the test thread while a test waits.

use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;

/// The longest a wait sleeps at the boundary before it checks again.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// How long a wait for a system that runs itself sleeps before it checks again.
const BACKGROUND_POLL_INTERVAL: Duration = Duration::from_millis(1);

/// Drives a system on the waiting thread, or only waits where the system runs itself.
///
/// Pekko's test kit waits on a queue while dispatcher threads run the
/// actors. A typed test waits for a system that runs itself in the same way.
/// The system of a `ManualRuntimeSetup` is driven by its caller, so the test
/// then waits as the classic test kit does (`TestKitBase::receive_one`): it delivers
/// one message of the system at a time, checking what it waits for between
/// deliveries, and sleeps briefly at the boundary when nothing is ready.
pub(crate) struct SystemDriver {
  system: WeakActorSystem,
}

impl SystemDriver {
  /// Drives `system`.
  pub(crate) fn new(system: WeakActorSystem) -> Self {
    Self { system }
  }

  /// Delivers the messages of a caller-driven system until `done` holds or `max`
  /// has passed, and returns whether `done` held.
  pub(crate) fn run_until(&self, max: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + max;
    loop {
      if done() {
        return true;
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
        // The scheduler's work whose time came during the last wait runs
        // here, before the wait gives up.
        drop(self.system.run_one_checked());
        return done();
      }
      match self.system.run_one_checked() {
        | Ok(true) => {},
        | Ok(false) => {
          self.system.await_envelope(remaining.min(POLL_INTERVAL));
        },
        | Err(_) => thread::sleep(remaining.min(BACKGROUND_POLL_INTERVAL)),
      }
    }
  }
}
