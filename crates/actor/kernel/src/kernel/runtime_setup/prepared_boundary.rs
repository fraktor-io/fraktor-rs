// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What one new actor system runs on, and the choice of it.

use alloc::format;
use alloc::string::String;

use fraktor_actor_domain::actor_system::RuntimeChoice;

use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::runtime_setup::{default_runtimes, RuntimeSource};
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "prepared_boundary_test.rs"]
mod tests;

/// What one new actor system runs on, made by a [`RuntimeSource`].
pub struct PreparedBoundary {
  boundary: Arc<dyn ShardBoundary>,
  setup: ActorSystemSetup,
  runs_itself: bool,
  caller_keeps_time: bool,
}

impl PreparedBoundary {
  /// Runs the system on `boundary`, which no other system uses, and creates it
  /// with `setup`. The caller of the system may drive it.
  pub const fn new(boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup) -> Self {
    Self { boundary, setup, runs_itself: false, caller_keeps_time: false }
  }

  /// Leaves all the work of the system to the threads of its dispatchers and its
  /// scheduler, as Pekko does (`Dispatcher.scala:146`). A caller cannot drive such
  /// a system: [`run_until_idle`](crate::kernel::actor::actor_system::ActorSystem::run_until_idle)
  /// and [`run_one`](crate::kernel::actor::actor_system::ActorSystem::run_one) panic.
  ///
  /// The boundary has to run the default dispatcher
  /// ([`ShardBoundary::runs_default_dispatcher`]) and to bring threads. Otherwise
  /// nobody runs the actors.
  #[must_use]
  pub const fn running_itself(mut self) -> Self {
    self.runs_itself = true;
    self
  }

  /// Leaves the timers of the system to the calls of the caller that drives it, even
  /// where the boundary and the setup would let the default scheduler, or that of an
  /// extension, have a thread. So a manual clock that stands still moves nothing behind
  /// the caller.
  #[must_use]
  pub const fn without_scheduler_thread(mut self) -> Self {
    self.caller_keeps_time = true;
    self
  }

  /// Finds what a new system runs on: `boundary` when the caller passed one, and
  /// otherwise the runtime of `setup` or the default of the binary.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when there is nothing to run on, when there is
  /// more than one choice, and when the runtime refuses.
  pub(crate) fn select(
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
  ) -> Result<Self, ConfigurationError> {
    Self::select_from(boundary, setup, default_runtimes::linked())
  }

  fn select_from(
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    defaults: &[fn() -> Arc<dyn RuntimeSource>],
  ) -> Result<Self, ConfigurationError> {
    let choice = RuntimeChoice::decide(setup.runtime_source().is_some(), defaults.len(), boundary.is_some());
    let prepared = match choice {
      | RuntimeChoice::UseBoundary => boundary.map(|boundary| Ok(Self::new(boundary, setup))),
      | RuntimeChoice::UseSetup => setup.runtime_source().map(|source| source.prepare(setup.clone())),
      | RuntimeChoice::UseDefault => defaults.first().map(|make| make().prepare(setup)),
      | RuntimeChoice::RefuseNoDefault => None,
      | RuntimeChoice::RefuseBoth => Some(Err(ConfigurationError::new(String::from(
        "unable to create the actor system: it was given a boundary, and its setup brings a runtime as well; \
         leave one of them out",
      )))),
      | RuntimeChoice::RefuseAmbiguousDefault => Some(Err(ConfigurationError::new(format!(
        "unable to create the actor system: its setup brings no runtime, and {} default runtimes are linked; \
         add a setup that brings the one to use",
        defaults.len()
      )))),
    };
    prepared.unwrap_or_else(|| {
      Err(ConfigurationError::new(String::from(
        "unable to create the actor system: its setup brings no runtime, and no default runtime is linked; \
         add a setup that brings one, such as BoundaryRuntimeSetup",
      )))
    })
  }

  /// Returns the boundary the system runs on.
  pub(crate) fn boundary(&self) -> &Arc<dyn ShardBoundary> {
    &self.boundary
  }

  /// Returns whether no caller may drive the system.
  pub(crate) const fn runs_itself(&self) -> bool {
    self.runs_itself
  }

  /// Returns whether the schedulers of the system get no thread.
  pub(crate) const fn caller_keeps_time(&self) -> bool {
    self.caller_keeps_time
  }

  /// Returns the boundary and the setup of the system.
  pub(crate) fn into_parts(self) -> (Arc<dyn ShardBoundary>, ActorSystemSetup) {
    (self.boundary, self.setup)
  }
}
