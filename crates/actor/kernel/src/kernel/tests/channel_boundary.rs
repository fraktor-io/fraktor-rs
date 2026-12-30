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

//! The kernel tests' shard boundary on the standard library.
//!
//! The kernel does not depend on the adaptor, not even in its tests (#931), so
//! the tests carry their own copy of the standard boundary.

extern crate std;

use core::time::Duration;
use std::{
  io::{self, Write},
  process,
  sync::Arc,
  time::Instant,
};

use super::{CondvarSignal, UnwindCatcher};
use crate::kernel::executor::ShardBoundary;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;

/// Gives a system the clock of the platform, the signal that wakes a thread
/// waiting for work, and a catcher.
pub(crate) struct ChannelBoundary {
  epoch: Instant,
  signal: Arc<CondvarSignal>,
}

impl ChannelBoundary {
  /// Creates a boundary with a clock and a wake signal.
  pub(crate) fn new() -> Self {
    Self { epoch: Instant::now(), signal: Arc::new(CondvarSignal::new()) }
  }
}

impl ShardBoundary for ChannelBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    process::exit(-1);
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    let signal: Arc<dyn WakeSignal> = self.signal.clone();
    Some(signal)
  }

  fn close(&self) {}
}
