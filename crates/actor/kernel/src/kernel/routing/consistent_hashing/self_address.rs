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

//! Where a consistent-hashing router finds the address of its system.

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_ref_provider::ActorRefProvider;
use crate::kernel::sync::Weak;

/// The `selfAddress` of the routing logic, which Pekko reads at the first use (`ConsistentHashing.scala:173-179`).
#[derive(Clone)]
pub(super) enum SelfAddress {
  /// The address is known.
  Known(Address),
  /// The address is the one of the provider when a ring is built. A remote provider has none until its transport
  /// listens. The reference is weak, because the system owns the router.
  OfProvider(Weak<dyn ActorRefProvider>),
}

impl SelfAddress {
  /// Reads the address with `read`, or returns `None` while the provider has none and when the system is gone.
  pub(super) fn with<R>(&self, read: impl FnOnce(&Address) -> R) -> Option<R> {
    match self {
      | Self::Known(address) => Some(read(address)),
      | Self::OfProvider(provider) => provider.upgrade()?.default_address().map(read),
    }
  }
}
