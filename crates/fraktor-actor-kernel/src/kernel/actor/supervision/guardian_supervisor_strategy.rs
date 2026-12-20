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

//! The setup that carries the strategy the user guardian applies.

use alloc::boxed::Box;
use core::fmt;

use crate::kernel::{actor::setup::Setup, actor::supervision::SupervisorStrategy, sync::Arc};

/// Creates the strategy the user guardian applies to the top-level actors.
///
/// Mirrors `pekko.actor.guardian-supervisor-strategy`: Pekko names a
/// `SupervisorStrategyConfigurator` class, whose `create()` gives each
/// system its own strategy when it builds `/user`; the port takes the
/// function itself. A system whose setup holds none uses
/// `SupervisorStrategy::default_strategy()`, as Pekko's default
/// `DefaultSupervisorStrategy` does.
#[derive(Clone)]
pub struct GuardianSupervisorStrategy {
  create: Arc<dyn Fn() -> SupervisorStrategy + Send + Sync>,
}

impl GuardianSupervisorStrategy {
  /// Creates a setup holding `create`, the function a system calls once
  /// to make the strategy its user guardian applies.
  pub fn new<F>(create: F) -> Self
  where
    F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
  {
    Self { create: Arc::from(Box::new(create) as Box<dyn Fn() -> SupervisorStrategy + Send + Sync>) }
  }

  /// Creates the strategy for one system.
  pub fn create(&self) -> SupervisorStrategy {
    (self.create)()
  }
}

impl Setup for GuardianSupervisorStrategy {}

impl fmt::Debug for GuardianSupervisorStrategy {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("GuardianSupervisorStrategy").finish_non_exhaustive()
  }
}
