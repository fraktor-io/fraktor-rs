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

//! The routers a deployment section can name beyond the built-in ones.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::String;
use core::fmt;

use super::deployment_section::DeploymentSection;
use crate::kernel::routing::router_config::CustomRouterConfig;
use crate::kernel::sync::Arc;

/// A function that creates a user's router from a section.
type RouterFactory = Arc<dyn Fn(&DeploymentSection) -> Arc<dyn CustomRouterConfig> + Send + Sync>;

/// The user's routers, each under the name a section's `router` gives.
///
/// Mirrors the class lookup of `Deployer.createRouterConfig`. The
/// original instantiates the class a section names by reflection,
/// handing its constructor the section's `Config`; the port looks the
/// name up here and calls the registered function with the section,
/// whose [`settings`](DeploymentSection::settings) hold the keys the
/// typed fields do not. A name no function is registered under is
/// refused when the deployer is built, as the original refuses a class
/// it cannot instantiate.
#[derive(Clone, Default)]
pub struct CustomRouterRegistry {
  factories: BTreeMap<String, RouterFactory>,
}

impl CustomRouterRegistry {
  /// Creates a registry with no routers.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers `factory` under `name`, replacing any function
  /// registered under it before.
  #[must_use]
  pub fn with_router<F>(mut self, name: &str, factory: F) -> Self
  where
    F: Fn(&DeploymentSection) -> Arc<dyn CustomRouterConfig> + Send + Sync + 'static,
  {
    self.factories.insert(
      String::from(name),
      Arc::from(Box::new(factory) as Box<dyn Fn(&DeploymentSection) -> Arc<dyn CustomRouterConfig> + Send + Sync>),
    );
    self
  }

  /// Creates the router registered under `name` from `section`, or
  /// `None` when nothing is registered under it.
  pub(crate) fn create(&self, name: &str, section: &DeploymentSection) -> Option<Arc<dyn CustomRouterConfig>> {
    self.factories.get(name).map(|factory| factory(section))
  }
}

impl fmt::Debug for CustomRouterRegistry {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_set().entries(self.factories.keys()).finish()
  }
}
