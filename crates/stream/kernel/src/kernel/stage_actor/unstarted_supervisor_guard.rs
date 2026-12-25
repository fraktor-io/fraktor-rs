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

//! Drop guard ensuring an unstarted [`StreamSupervisorActor`] shuts down its shared state
//! even when its parent stops before processing `Supervise` (`abort_unstarted_child`).

use alloc::string::String;

use portable_atomic::{AtomicBool, Ordering};

use super::{StreamSupervisorActor, SupervisorAborts};
use crate::kernel::{
  materializer::RetainedRegistry,
  sync::{Arc, LockCell},
};

/// Holds the shared lifecycle state for a [`StreamSupervisorActor`] until its [`Props`] factory
/// actually starts the actor.
///
/// If the parent terminates before `Supervise` runs and `abort_unstarted_child` drops the
/// unstarted `Props` without calling `StreamSupervisorActor::post_stop`, dropping this guard
/// runs the same shutdown cleanup (`have_shut_down`, `retained_registry.shutdown_all()`, and
/// `aborts` outside the lock).
pub(crate) struct UnstartedSupervisorGuard {
  started: AtomicBool,
  dispatcher: String,
  aborts: Arc<LockCell<SupervisorAborts>>,
  have_shut_down: Arc<AtomicBool>,
  retained_registry: Arc<RetainedRegistry>,
}

impl UnstartedSupervisorGuard {
  /// Wraps shared supervisor state until the actor factory runs.
  pub(crate) const fn new(
    dispatcher: String,
    aborts: Arc<LockCell<SupervisorAborts>>,
    have_shut_down: Arc<AtomicBool>,
    retained_registry: Arc<RetainedRegistry>,
  ) -> Self {
    Self { started: AtomicBool::new(false), dispatcher, aborts, have_shut_down, retained_registry }
  }

  /// Marks the supervisor actor as started and constructs it with the shared state.
  pub(crate) fn start_actor(&self) -> StreamSupervisorActor {
    self.started.store(true, Ordering::Release);
    StreamSupervisorActor::new(
      self.dispatcher.clone(),
      self.aborts.clone(),
      self.have_shut_down.clone(),
      self.retained_registry.clone(),
    )
  }
}

impl Drop for UnstartedSupervisorGuard {
  fn drop(&mut self) {
    if self.started.load(Ordering::Acquire) {
      return;
    }
    StreamSupervisorActor::shutdown_state(&self.aborts, &self.have_shut_down, &self.retained_registry);
  }
}
