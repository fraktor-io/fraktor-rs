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

//! Cancellation handle and active-count guard for a process shutdown hook.

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::sync::Arc;
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};

/// Decrements the active-hooks counter at most once across hook execution,
/// cancellation, or unexecuted drop.
pub(crate) struct ActiveHookGuard {
  settled: Arc<AtomicBool>,
  active_hooks: Arc<AtomicUsize>,
}

impl ActiveHookGuard {
  pub(crate) fn new(settled: Arc<AtomicBool>, active_hooks: Arc<AtomicUsize>) -> Self {
    Self { settled, active_hooks }
  }

  pub(crate) fn settle(&self) {
    if !self.settled.swap(true, Ordering::AcqRel) {
      self.active_hooks.fetch_sub(1, Ordering::AcqRel);
    }
  }
}

impl Drop for ActiveHookGuard {
  fn drop(&mut self) {
    self.settle();
  }
}

/// A [`Cancellable`] handle for a hook registered with [`ShutdownHooks`].
///
/// Mirrors the anonymous `Cancellable` returned by
/// `CoordinatedShutdown.addCancellableJvmShutdownHook`
/// (`CoordinatedShutdown.scala:843-861`).
pub(crate) struct ShutdownHookHandle {
  hooks: Arc<dyn ShutdownHooks>,
  id: ShutdownHookId,
  cancelled: AtomicBool,
  settled: Arc<AtomicBool>,
  active_hooks: Arc<AtomicUsize>,
}

impl ShutdownHookHandle {
  pub(crate) fn new(
    hooks: Arc<dyn ShutdownHooks>,
    id: ShutdownHookId,
    settled: Arc<AtomicBool>,
    active_hooks: Arc<AtomicUsize>,
  ) -> Self {
    Self { hooks, id, cancelled: AtomicBool::new(false), settled, active_hooks }
  }
}

impl Cancellable for ShutdownHookHandle {
  fn cancel(&self) -> bool {
    match self.hooks.remove_hook(self.id) {
      | Ok(true) => {
        self.cancelled.store(true, Ordering::Release);
        if !self.settled.swap(true, Ordering::AcqRel) {
          self.active_hooks.fetch_sub(1, Ordering::AcqRel);
        }
        true
      },
      | Ok(false) | Err(ShutdownHookError::ShutdownInProgress) => false,
    }
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}
