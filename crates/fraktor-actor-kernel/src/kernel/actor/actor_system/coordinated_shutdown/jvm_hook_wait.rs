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

//! The bounded wait of the system process shutdown hook for its run
//! (`initJvmHook`, `CoordinatedShutdown.scala:278-296`).

use alloc::format;
use alloc::string::String;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::{SignalWaker, WaitDeadline};
use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownFuture;
use crate::kernel::actor::logging::LogLevel;
#[cfg(feature = "blocking-api")]
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::execution_host;

/// Polls the run until it completes or, with blocking waits, until `timeout`
/// passes, logging a failed or timed-out run through `log`.
#[cfg(feature = "blocking-api")]
pub(super) fn await_jvm_hook_run(
  mut future: CoordinatedShutdownFuture,
  timeout: Duration,
  log: impl Fn(LogLevel, String),
) {
  let deadline = WaitDeadline::after(timeout);
  let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
  let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
  let mut context = Context::from_waker(&waker);
  loop {
    if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
      if let Err(error) = outcome {
        log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown failed: {error}"));
      }
      return;
    }
    if deadline.passed() {
      log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown timed out after {timeout:?}"));
      return;
    }
    match &sleeper {
      | Some(sleeper) => deadline.pause(Some(sleeper.signal()), Duration::MAX),
      | None => return,
    }
  }
}

#[cfg(not(feature = "blocking-api"))]
pub(super) fn await_jvm_hook_run(
  mut future: CoordinatedShutdownFuture,
  _timeout: Duration,
  log: impl Fn(LogLevel, String),
) {
  let waker = Waker::noop();
  let mut context = Context::from_waker(waker);
  if let Poll::Ready(Err(error)) = Pin::new(&mut future).poll(&mut context) {
    log(LogLevel::Warning, format!("CoordinatedShutdown from JVM shutdown failed: {error}"));
  }
}
