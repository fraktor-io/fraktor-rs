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

//! Which node gets the next routee.

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::sync::atomic::Ordering;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deploy, DeployedRouter},
    error::ConfigurationError,
  },
  routing::router_config::PoolRouteePlacement,
  sync::{Arc, SharedU64},
};
use fraktor_remote_domain::remote_deployer::RouterFallbackVerdict;

use crate::kernel::remote_deployer::RemoteScope;

/// The nodes of a remote pool, and the number of routees that got one.
///
/// Mirrors the state of `RemoteRouterConfig` (`RemoteRouterConfig.scala:49-52`): its iterator over the nodes and its
/// counter for the names go on together, so one number stands for both.
#[derive(Debug)]
pub(crate) struct RemoteRouterPlacement {
  nodes: Vec<Address>,
  placed: SharedU64,
  /// The placement of the local pool, when that is a remote pool itself.
  local: Option<Arc<dyn PoolRouteePlacement>>,
}

impl RemoteRouterPlacement {
  /// Creates the placement of a pool that has no routees yet. `nodes` is not empty.
  pub(super) const fn new(nodes: Vec<Address>, local: Option<Arc<dyn PoolRouteePlacement>>) -> Self {
    Self { nodes, placed: SharedU64::new(0), local }
  }

  pub(super) fn nodes(&self) -> &[Address] {
    &self.nodes
  }

  pub(super) const fn local(&self) -> Option<&Arc<dyn PoolRouteePlacement>> {
    self.local.as_ref()
  }
}

impl PoolRouteePlacement for RemoteRouterPlacement {
  /// Names the routees `c1`, `c2` and so on (`RemoteRouterConfig.scala:58-73`).
  fn next_routee_deploy(&self, routee_router: DeployedRouter) -> (String, Deploy) {
    let placed = self.placed.fetch_add(1, Ordering::Relaxed);
    let index = (placed % self.nodes.len() as u64) as usize;
    let scope = RemoteScope { node: self.nodes[index].clone() };
    (format!("c{}", placed + 1), Deploy { router: routee_router, scope: scope.into(), ..Deploy::default() })
  }

  fn with_fallback(
    &self,
    other: Option<&Arc<dyn PoolRouteePlacement>>,
  ) -> Result<Arc<dyn PoolRouteePlacement>, ConfigurationError> {
    let other = other.and_then(|other| other.downcast_ref::<Self>());
    match RouterFallbackVerdict::of(other.is_some(), other.is_some_and(|other| other.local.is_some())) {
      | RouterFallbackVerdict::RefuseNested => {
        Err(ConfigurationError::new(String::from("RemoteRouterConfig is not allowed to wrap a RemoteRouterConfig")))
      },
      // Behind the other remote pool, or without one, is a pool that has no placement.
      | RouterFallbackVerdict::LayerOverItsLocal | RouterFallbackVerdict::LayerOverIt => {
        let local = self.local.as_ref().map(|local| local.with_fallback(None)).transpose()?;
        Ok(Arc::from(Box::new(Self::new(self.nodes.clone(), local)) as Box<dyn PoolRouteePlacement>))
      },
    }
  }

  fn equals(&self, other: &dyn PoolRouteePlacement) -> bool {
    other
      .downcast_ref::<Self>()
      .is_some_and(|other| self.nodes == other.nodes && self.local.as_deref() == other.local.as_deref())
  }
}
