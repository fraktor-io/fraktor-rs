// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One OS shutdown handler registration of the process-wide shutdown hooks.

use core::{
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicU8, Ordering},
};
use std::{io, panic};

#[cfg(test)]
#[path = "setup_stage_test.rs"]
mod tests;

const PENDING: u8 = 0;
const IN_FLIGHT: u8 = 1;
const REGISTERED: u8 = 2;

/// One OS shutdown handler registration (`atexit`, a signal watcher, or a
/// console control handler) that `StdShutdownHooks::add_hook` sets up lazily.
pub(super) struct SetupStage {
  state: AtomicU8,
}

impl SetupStage {
  /// Creates a stage whose registration has not run yet.
  pub(super) const fn new() -> Self {
    Self { state: AtomicU8::new(PENDING) }
  }

  /// Runs `register` if this stage is pending and returns `Ok` exactly when
  /// the stage is registered.
  ///
  /// A registration that fails or unwinds returns the stage to pending, so the
  /// next call tries it again; a successful one is never repeated. While
  /// another caller registers the stage, this call returns
  /// [`io::ErrorKind::WouldBlock`] without running `register`.
  pub(super) fn ensure_registered(&self, register: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    match self.state.compare_exchange(PENDING, IN_FLIGHT, Ordering::AcqRel, Ordering::Acquire) {
      | Ok(_) => {},
      | Err(REGISTERED) => return Ok(()),
      | Err(_) => {
        return Err(io::Error::new(io::ErrorKind::WouldBlock, "another caller is registering this shutdown handler"));
      },
    }
    let outcome = panic::catch_unwind(AssertUnwindSafe(register));
    let registered = matches!(outcome, Ok(Ok(())));
    self.state.store(if registered { REGISTERED } else { PENDING }, Ordering::Release);
    outcome.unwrap_or_else(|payload| panic::resume_unwind(payload))
  }
}
