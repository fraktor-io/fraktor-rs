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

//! A router written by the user, named by a deployment section.

use core::fmt;

use crate::kernel::{
  actor::supervision::{ActorError, IntoCallbackResult},
  routing::Router,
  sync::Arc,
};

/// A router whose logic and routees the user writes.
///
/// Mirrors `org.apache.pekko.routing.CustomRouterConfig`: the router
/// head runs on the default dispatcher and creates no routees of its
/// own; it starts with the routees of the [`Router`] it is given.
/// Created from a deployment section through a
/// [`CustomRouterRegistry`](crate::kernel::actor::deploy::CustomRouterRegistry).
/// Two configurations are equal when they are the same object.
use core::ptr;
pub trait CustomRouterConfig: Send + Sync {
  /// Creates the router of one router head.
  ///
  /// Mirrors `RouterConfig.createRouter`: called once for each actor
  /// created with this configuration.
  ///
  /// # Errors
  ///
  /// A returned error refuses the actor with a `ConfigurationException` that
  /// keeps it as the cause, as an exception thrown inside the `try` of
  /// `ActorRefProvider.scala:745-762` does. A panic the host can catch is
  /// treated the same.
  fn create_router(&self) -> Result<Router, ActorError>;
}

impl<E> IntoCallbackResult<Arc<dyn CustomRouterConfig>, E> for Arc<dyn CustomRouterConfig> {
  fn into_callback_result(self) -> Result<Self, E> {
    Ok(self)
  }
}

impl PartialEq for dyn CustomRouterConfig {
  fn eq(&self, other: &Self) -> bool {
    ptr::addr_eq(self, other)
  }
}

impl fmt::Debug for dyn CustomRouterConfig {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "CustomRouterConfig({:p})", self)
  }
}
