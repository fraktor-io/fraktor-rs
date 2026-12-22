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

//! The router a recipe takes from its deployment section.

use alloc::string::String;

use crate::kernel::{
  actor::supervision::SupervisorStrategy, routing::router_config::RouterConfig, routing::Resizer, sync::Arc,
};

/// Marks a recipe as a router whose kind, routees, and size come from
/// the deployment section of the path it is created at.
///
/// Mirrors `org.apache.pekko.routing.FromConfig`: the dispatcher of the
/// router head, the resizer and the supervisor strategy. A creation through
/// [`Props::with_from_config`](crate::kernel::actor::Props::with_from_config)
/// takes the section's router, which keeps the resizer and the strategy of
/// this value when the section sets none, as `overrideUnsetConfig` does with
/// a `FromConfig`, which is a pool. With no section, or a `from-code` one, the
/// creation is refused with a `ConfigurationException`.
#[derive(Clone, Debug, Default)]
pub struct FromConfig {
  /// The dispatcher of the router head, when one is named. A section
  /// router replaces it with the default dispatcher, as the original's
  /// section routers do not read one.
  pub router_dispatcher: Option<String>,
  resizer: Option<Arc<dyn Resizer>>,
  supervisor_strategy: Option<SupervisorStrategy>,
}

impl FromConfig {
  /// Returns a copy of this value with `resizer`.
  ///
  /// Mirrors `FromConfig.withResizer`.
  #[must_use]
  pub fn with_resizer(mut self, resizer: impl Resizer) -> Self {
    self.resizer = Some(<dyn Resizer>::shared(resizer));
    self
  }

  /// Returns a copy of this value with `strategy` for the routees.
  ///
  /// Mirrors `FromConfig.withSupervisorStrategy`.
  #[must_use]
  pub fn with_supervisor_strategy(mut self, strategy: SupervisorStrategy) -> Self {
    self.supervisor_strategy = Some(strategy);
    self
  }

  /// Returns the resizer, when one is set.
  pub fn resizer(&self) -> Option<&dyn Resizer> {
    self.resizer.as_deref()
  }

  /// Returns the resizer as a router configuration shares it.
  pub(crate) fn shared_resizer(&self) -> Option<&Arc<dyn Resizer>> {
    self.resizer.as_ref()
  }

  /// Returns the strategy set for the routees, or `None` for
  /// `Pool.defaultSupervisorStrategy`.
  pub fn supervisor_strategy(&self) -> Option<&SupervisorStrategy> {
    self.supervisor_strategy.as_ref()
  }
}

impl PartialEq for FromConfig {
  /// Compares the head's dispatcher, the resizer and the strategy, the
  /// strategies as Pekko's strategies compare, with an unset strategy read as
  /// `Pool.defaultSupervisorStrategy`, as [`RouterConfig`] compares them.
  ///
  /// [`RouterConfig`]: crate::kernel::routing::router_config::RouterConfig
  fn eq(&self, other: &Self) -> bool {
    let strategy =
      |config: &Self| config.supervisor_strategy.clone().unwrap_or_else(RouterConfig::default_pool_strategy);
    self.router_dispatcher == other.router_dispatcher
      && <dyn Resizer>::options_equal_as_pekko(self.resizer(), other.resizer())
      && strategy(self).equals_as_pekko(&strategy(other))
  }
}
