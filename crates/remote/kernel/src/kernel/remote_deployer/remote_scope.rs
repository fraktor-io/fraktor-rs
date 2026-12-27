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

//! The scope of a deployment whose actors live on another node.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::deploy::Scope, message::Message, sync::Arc};
use fraktor_actor_kernel_domain::actor::{Address, DeploySetting};

/// The actors live on the node with this address.
///
/// Mirrors `org.apache.pekko.remote.RemoteScope` (`RemoteDeployer.scala:27-30`). A deployment holds and carries this
/// scope. No provider creates an actor on the other node by it yet.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RemoteScope {
  /// The address of the node.
  pub node: Address,
}

impl Scope for RemoteScope {
  /// Keeps this scope over every other one (`RemoteDeployer.scala:29`).
  fn with_fallback(&self, _other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    Some(Arc::from(Box::new(self.clone()) as Box<dyn Scope>))
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref::<Self>() == Some(self)
  }

  fn to_message(&self) -> Message {
    Message::new(self.clone())
  }
}

impl From<RemoteScope> for DeploySetting<Arc<dyn Scope>> {
  /// The given scope, so that a deployment is written as `Deploy { scope: remote_scope.into(), ..Deploy::default() }`.
  fn from(scope: RemoteScope) -> Self {
    Self::Given(Arc::from(Box::new(scope) as Box<dyn Scope>))
  }
}
