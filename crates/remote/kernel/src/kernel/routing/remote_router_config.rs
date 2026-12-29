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

//! A pool whose routees are deployed on other nodes.

use alloc::{boxed::Box, string::String, vec::Vec};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::error::ConfigurationError,
  routing::router_config::{PoolRouteePlacement, RouterConfig},
  sync::Arc,
};

use super::RemoteRouterPlacement;

/// A pool that deploys its routees on the given nodes, one after the other and then from the first one again.
///
/// Mirrors `org.apache.pekko.remote.routing.RemoteRouterConfig` (`RemoteRouterConfig.scala:42-93`). A recipe and a
/// deployment take it as the [`RouterConfig`] that it turns into. That one is the local pool, which keeps the size,
/// the strategy, the dispatcher and the resizer, together with a [`PoolRouteePlacement`]. The clones of a pool share
/// the count of its routees.
///
/// No router creates its routees on other nodes yet. The provider will do that by the deployment of the routee.
///
/// ```
/// # use fraktor_remote_testkit as _;
/// use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
/// use fraktor_actor_domain::actor::Address;
/// use fraktor_remote_kernel::kernel::routing::RemoteRouterConfig;
///
/// let nodes = vec![Address::with_host_port("pekko", "sys", "wallace", 7355)];
/// let remote = RemoteRouterConfig::new(RouterConfig::new(PoolKind::RoundRobin, 3), nodes)?;
/// let router: RouterConfig = remote.clone().into();
/// assert_eq!(router.nr_of_instances, 3);
/// assert_eq!(RemoteRouterConfig::from_pool(&router), Some(remote));
/// # Ok::<(), fraktor_actor_kernel::kernel::actor::error::ConfigurationError>(())
/// ```
#[derive(Clone, Debug)]
pub struct RemoteRouterConfig {
  local: RouterConfig,
  nodes: Vec<Address>,
  placement: Arc<dyn PoolRouteePlacement>,
}

impl RemoteRouterConfig {
  /// Deploys the routees of `local` on `nodes`, in that order. A node that is there twice gets two turns.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when `nodes` is empty (`RemoteRouterConfig.scala:44`).
  pub fn new(local: RouterConfig, nodes: Vec<Address>) -> Result<Self, ConfigurationError> {
    if nodes.is_empty() {
      return Err(ConfigurationError::new(String::from("Must specify list of remote target.nodes")));
    }
    let placement = RemoteRouterPlacement::new(nodes.clone(), local.routee_placement().cloned());
    Ok(Self { local, nodes, placement: Arc::from(Box::new(placement) as Box<dyn PoolRouteePlacement>) })
  }

  /// Returns the remote pool that `pool` was made from, or `None` when it is a local one.
  #[must_use]
  pub fn from_pool(pool: &RouterConfig) -> Option<Self> {
    let placement = pool.routee_placement()?;
    let remote = placement.downcast_ref::<RemoteRouterPlacement>()?;
    let local = pool.clone().with_routee_placement(remote.local().cloned());
    Some(Self { local, nodes: remote.nodes().to_vec(), placement: Arc::clone(placement) })
  }

  /// Returns the pool that creates the routees.
  #[must_use]
  pub const fn local(&self) -> &RouterConfig {
    &self.local
  }

  /// Returns the nodes, in the order in which they get their routees.
  #[must_use]
  pub fn nodes(&self) -> &[Address] {
    &self.nodes
  }
}

impl PartialEq for RemoteRouterConfig {
  /// Compares the local pools and the nodes, as the case class does. The count of the routees is no part of it.
  fn eq(&self, other: &Self) -> bool {
    self.local == other.local && self.nodes == other.nodes
  }
}

impl From<RemoteRouterConfig> for RouterConfig {
  fn from(remote: RemoteRouterConfig) -> Self {
    remote.local.with_routee_placement(Some(remote.placement))
  }
}
