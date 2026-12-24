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
use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_value::is_running_jvm_hook;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::termination::TerminationFuture;
#[cfg(feature = "blocking-api")]
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
use fraktor_actor_kernel_domain::actor::SystemTerminateDecision;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::thread::{NoThread, ThreadFactory};
use fraktor_actor_port::ProcessExit;

/// The exit code and the exit the run uses, shared by the run and its timeout
/// waiter so that the process exits at most once.
#[derive(Clone)]
pub(super) struct ProcessExitContext {
  pub(super) exit_code: i32,
  #[cfg(feature = "blocking-api")]
  pub(super) phase_timeout: Duration,
  pub(super) process_exit: Option<Arc<dyn ProcessExit>>,
  #[cfg(feature = "blocking-api")]
  pub(super) thread_factory: MonitorableThreadFactory,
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
    if wait_clock.is_none() || self.process_exit.is_none() || !self.thread_factory.has_threads() {
      return Ok(());
    }
    let (exit, when_terminated) = (self.clone(), when_terminated.clone());
    let thread = self.thread_factory.new_thread(Box::new(move || {
      if when_terminated.try_await_result(exit.phase_timeout).is_err()
        && SystemTerminateDecision::should_exit_now(true, is_running_jvm_hook())
      {
        exit.exit_now();
      }
    }));
    thread.start()
  }
}
