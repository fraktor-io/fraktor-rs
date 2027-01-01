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
use crate::kernel::actor::supervision::{ActorError, IntoCallbackResult};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::routing::router_config::CustomRouterConfig;
use crate::kernel::sync::Arc;

/// A function that creates a user's router from a section.
type RouterFactory = Arc<dyn Fn(&DeploymentSection) -> Result<Arc<dyn CustomRouterConfig>, ActorError> + Send + Sync>;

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
  factories: DropOneByOne<BTreeMap<String, RouterFactory>>,
}

impl CustomRouterRegistry {
  /// Creates a registry with no routers.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers `factory` under `name`, replacing any function
  /// registered under it before.
  ///
  /// `factory` returns the router, or a `Result` when it can fail
  /// ([`IntoCallbackResult`]). An error it returns, or a panic the host can catch, refuses the
  /// deployment with
  /// [`DeployError::RouterInstantiation`](super::DeployError::RouterInstantiation).
  #[must_use]
  pub fn with_router<F, R>(mut self, name: &str, factory: F) -> Self
  where
    F: Fn(&DeploymentSection) -> R + Send + Sync + 'static,
    R: IntoCallbackResult<Arc<dyn CustomRouterConfig>>,
  {
    let factory = move |section: &DeploymentSection| factory(section).into_callback_result();
    let factory: RouterFactory = Arc::from(Box::new(factory)
      as Box<dyn Fn(&DeploymentSection) -> Result<Arc<dyn CustomRouterConfig>, ActorError> + Send + Sync>);
    drop(DropOneByOne(self.factories.insert(String::from(name), factory)));
    self
  }

  /// Creates the router registered under `name` from `section`, or
  /// `None` when nothing is registered under it.
  pub(crate) fn create(
    &self,
    name: &str,
    section: &DeploymentSection,
  ) -> Option<Result<Arc<dyn CustomRouterConfig>, ActorError>> {
    let factory = self.factories.get(name)?;
    Some(ActorError::catch(|| factory(section)).map_err(ActorError::from_panic_payload))
  }
}

impl fmt::Debug for CustomRouterRegistry {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_set().entries(self.factories.keys()).finish()
  }
}
