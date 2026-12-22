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
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
use fraktor_actor_kernel_domain::actor::SystemTerminateDecision;
use fraktor_actor_port::ProcessExit;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::ThreadFactory;

/// The exit code and the exit the run uses, shared by the run and its timeout
/// waiter so that the process exits at most once.
#[derive(Clone)]
pub(super) struct ProcessExitContext {
  pub(super) exit_code: i32,
  #[cfg(feature = "blocking-api")]
  pub(super) phase_timeout: Duration,
  pub(super) process_exit: Option<Arc<dyn ProcessExit>>,
  #[cfg(feature = "blocking-api")]
  pub(super) thread_factory: Option<Arc<dyn ThreadFactory>>,
  pub(super) exited: Arc<AtomicBool>,
}

impl ProcessExitContext {
  pub(super) fn exit_now(&self) {
    if let Some(process_exit) = self.process_exit.as_ref().filter(|_| !self.exited.swap(true, Ordering::AcqRel)) {
      process_exit.exit(self.exit_code);
    }
  }

  #[cfg(feature = "blocking-api")]
  /// Starts no waiter without a wait clock, which the phase timeout needs.
  pub(super) fn spawn_timeout_exit_waiter(&self, when_terminated: &TerminationFuture, wait_clock: Option<Duration>) {
    let Some(thread_factory) = wait_clock.and(self.process_exit.as_ref()).and(self.thread_factory.clone()) else {
      return;
    };
    let (exit, when_terminated) = (self.clone(), when_terminated.clone());
    thread_factory.spawn(Box::new(move || {
      if when_terminated.try_await_result(exit.phase_timeout).is_err()
        && SystemTerminateDecision::should_exit_now(true, is_running_jvm_hook())
      {
        exit.exit_now();
      }
    }));
  }
}
