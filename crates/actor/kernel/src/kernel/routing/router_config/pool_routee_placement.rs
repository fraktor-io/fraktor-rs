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

//! Where the routees of a pool are deployed, when a provider decides that.

use alloc::string::String;
use core::{any::Any, fmt::Debug};

use crate::kernel::{
  actor::{
    deploy::{Deploy, DeployedRouter},
    error::ConfigurationError,
  },
  sync::Arc,
};

/// The name and the deployment of each routee that a pool creates.
///
/// Stands for what `RemoteRouterConfig` adds to the pool that it wraps (`RemoteRouterConfig.scala:42-93`): it
/// overrides `newRoutee` and `withFallback`, and delegates everything else to its local pool. A
/// [`RouterConfig`](super::RouterConfig) is that local pool, and it carries the placement.
///
/// No router asks a placement for its routees yet. A pool with one creates its routees in this system.
pub trait PoolRouteePlacement: Any + Debug + Send + Sync {
  /// Returns the name and the deployment of the next routee, whose recipe carries `routee_router`.
  ///
  /// The clones of a pool share its placement, so a resizer goes on where the first routees ended
  /// (`RemoteRouterConfig.scala:49-52, 58-73`).
  fn next_routee_deploy(&self, routee_router: DeployedRouter) -> (String, Deploy);

  /// Returns the placement of the pool that this one's pool makes when it is layered over another router, whose
  /// placement is `other`. It begins at its first routee again, as the `copy` does
  /// (`RemoteRouterConfig.scala:85-91`).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the two do not layer.
  fn with_fallback(
    &self,
    other: Option<&Arc<dyn PoolRouteePlacement>>,
  ) -> Result<Arc<dyn PoolRouteePlacement>, ConfigurationError>;

  /// Returns whether `other` is an equal placement of the same type. The routees that were placed so far do not
  /// count.
  fn equals(&self, other: &dyn PoolRouteePlacement) -> bool;
}

impl dyn PoolRouteePlacement {
  /// Returns this placement as a `T`, or `None` when it has another type.
  #[must_use]
  pub fn downcast_ref<T: PoolRouteePlacement>(&self) -> Option<&T> {
    (self as &dyn Any).downcast_ref()
  }
}

impl PartialEq for dyn PoolRouteePlacement {
  fn eq(&self, other: &Self) -> bool {
    self.equals(other)
  }
}

impl Eq for dyn PoolRouteePlacement {}
