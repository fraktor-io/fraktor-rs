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

//! The scope of a deployment whose actors live in this system.

use fraktor_actor_kernel_domain::actor::DeploySetting;

use super::scope::Scope;
use crate::kernel::{
  message::Message,
  sync::{arc_dyn, Arc},
};

/// The actors are local to this system.
///
/// Mirrors `org.apache.pekko.actor.LocalScope` (`Deployer.scala:186-204`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LocalScope;

impl Scope for LocalScope {
  /// Keeps this scope over every other one (`Deployer.scala:203`).
  fn with_fallback(&self, _other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    Some(arc_dyn(*self, |scope| scope))
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref::<Self>().is_some()
  }

  fn to_message(&self) -> Message {
    Message::new(*self)
  }
}

impl From<LocalScope> for DeploySetting<Arc<dyn Scope>> {
  /// The given local scope, so that `Deploy.local` (`Deployer.scala:31`) is written as
  /// `Deploy { scope: LocalScope.into(), ..Deploy::default() }`.
  fn from(scope: LocalScope) -> Self {
    Self::Given(arc_dyn(scope, |scope| scope))
  }
}
