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

//! The process exit a coordinated shutdown performs once its run ends.

#[cfg(feature = "blocking-api")]
use alloc::boxed::Box;
#[cfg(feature = "blocking-api")]
use core::time::Duration;
use portable_atomic::{AtomicBool, Ordering};

#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::TerminationWaitError;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_value::is_running_jvm_hook;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
use fraktor_actor_domain::actor::SystemTerminateDecision;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::ProcessExit;

/// The name of the thread that ends the process (`CoordinatedShutdown.scala:261`).
#[cfg(feature = "blocking-api")]
const EXIT_THREAD_NAME: &str = "CoordinatedShutdown-exit";

/// The exit code and the exit the run uses, shared by the run and its timeout
/// waiter so that the process exits at most once.
#[derive(Clone)]
pub(super) struct ProcessExitContext {
  pub(super) exit_code: i32,
  #[cfg(feature = "blocking-api")]
  pub(super) phase_timeout: Duration,
  pub(super) process_exit: Option<Arc<dyn ProcessExit>>,
  #[cfg(feature = "blocking-api")]
  pub(super) threads: Option<Arc<dyn ThreadSpawner>>,
  pub(super) exited: Arc<AtomicBool>,
}

impl ProcessExitContext {
  pub(super) fn exit_now(&self) {
    if let Some(process_exit) = self.process_exit.as_ref().filter(|_| !self.exited.swap(true, Ordering::AcqRel)) {
      process_exit.exit(self.exit_code);
    }
  }

  /// Starts the thread that exits the process when the system has not ended
  /// within the timeout of the phase (`CoordinatedShutdown.scala:248-263`).
  /// A system whose end failed has ended: `Await.ready` only waits for it.
  /// The original makes the thread without the factory of the system, so it has a name
  /// of its own and takes no number.
  ///
  /// Starts no waiter without a wait clock, which the phase timeout needs, and
  /// none on a platform without threads.
  ///
  /// # Errors
  ///
  /// Returns [`NoThread`] when the platform refuses the thread.
  #[cfg(feature = "blocking-api")]
  pub(super) fn spawn_timeout_exit_waiter(
    &self,
    when_terminated: &TerminationFuture,
    wait_clock: Option<Duration>,
  ) -> Result<(), NoThread> {
    let Some(threads) = self.threads.as_ref().filter(|_| wait_clock.is_some() && self.process_exit.is_some()) else {
      return Ok(());
    };
    let (exit, when_terminated) = (self.clone(), when_terminated.clone());
    threads.spawn(
      EXIT_THREAD_NAME,
      Box::new(move || {
        let waited = when_terminated.try_await_result(exit.phase_timeout);
        if matches!(waited, Err(TerminationWaitError::WaitTimedOut))
          && SystemTerminateDecision::should_exit_now(true, is_running_jvm_hook())
        {
          exit.exit_now();
        }
      }),
    )
  }
}
