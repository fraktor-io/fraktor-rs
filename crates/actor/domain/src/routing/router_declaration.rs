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

//! Which sides name a router for a new actor, and whether the provider warns of it.

#[cfg(test)]
#[path = "router_declaration_test.rs"]
mod tests;

/// Whether the code and the deployment name a router for the path of a new actor.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RouterDeclaration {
  /// Whether the `Props` of the actor name a router.
  pub in_code: bool,
  /// Whether the deployment has an entry for the path that names a router.
  pub in_config: bool,
}

impl RouterDeclaration {
  /// Returns whether the provider warns that the router of the deployment is ignored, where
  /// `is_checked` is `pekko.actor.debug.router-misconfiguration` (`ActorRefProvider.scala:677-685`).
  ///
  /// Only `Props` without a router let the provider look at the deployment. A router that they name
  /// takes the settings of the deployment, so nothing is ignored then.
  #[must_use]
  pub const fn warns_of_ignored_router(self, is_checked: bool) -> bool {
    is_checked && !self.in_code && self.in_config
  }
}
