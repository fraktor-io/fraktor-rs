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

//! The end of a system on a thread of the platform.

use alloc::boxed::Box;
use alloc::format;
use core::time::Duration;

use super::end_wait::EndWait;
use crate::kernel::actor::actor_system::system_platform::SystemPlatform;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::execution_host;

/// Ends a system whose owner is gone and that no thread of a dispatcher can
/// finish alone.
///
/// The system holds itself until it has ended
/// ([`Executor::keep_alive_until_terminated`](crate::kernel::executor::Executor::keep_alive_until_terminated)),
/// so the job holds nothing. A job that is dropped before it ran releases the
/// system, and no callback of the user runs for that.
pub(super) struct ShutdownJob {
  system: WeakActorSystem,
  limit: Duration,
  started: bool,
}

impl ShutdownJob {
  /// Hands the end of `system`, which holds itself already, to a thread of the
  /// platform. A platform without threads, or one that refuses the job, drops it, and
  /// that releases the system.
  pub(super) fn start(system: WeakActorSystem, limit: Duration, platform: &SystemPlatform) {
    let job = Self { system, limit, started: false };
    if let Some(threads) = platform.thread_spawner() {
      let name = format!("{}-shutdown", platform.system_name());
      // The refusal has dropped the job.
      threads.spawn(&name, Box::new(move || job.run())).unwrap_or_default();
    }
  }

  /// Ends the system within the limit, and releases what is left of it after that.
  fn run(mut self) {
    self.started = true;
    self.system.if_present(|system| {
      let executor = system.upgrade();
      let end = || {
        let Some(extensions) = executor.extension_registry() else {
          return;
        };
        executor.abandon();
        system.terminate();
        let over = EndWait::new(&executor, extensions.setup()).run_bounded(self.limit);
        EndWait::settle(&executor, over);
      };
      execution_host::settle_unwind(end, || EndWait::settle(&executor, false));
    });
  }
}

impl Drop for ShutdownJob {
  fn drop(&mut self) {
    if !self.started {
      self.system.if_present(|system| {
        let executor = system.upgrade();
        executor.abandon();
        EndWait::settle(&executor, false);
      });
    }
  }
}
