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

//! The recipient of a message to another system (`RemoteActorRefProvider.scala:716-830`).

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel_domain::actor::Address;

/// What a transport is told of the reference it sends to.
///
/// An [`ActorRef`] stands for every kind of reference, so that a caller sees no difference. This is the part
/// of Pekko's `RemoteActorRef` that a transport reads: the reference with its path, and the address of this
/// system towards the other one (`localAddressToUse`).
#[derive(Clone, Copy, Debug)]
pub struct RemoteActorRef<'a> {
  reference: &'a ActorRef,
  local_address: &'a Address,
}

impl<'a> RemoteActorRef<'a> {
  pub(super) const fn new(reference: &'a ActorRef, local_address: &'a Address) -> Self {
    Self { reference, local_address }
  }

  /// The reference that was sent to.
  #[must_use]
  pub const fn reference(&self) -> &'a ActorRef {
    self.reference
  }

  /// The address of this system that the other one knows (`localAddressToUse`).
  #[must_use]
  pub const fn local_address_to_use(&self) -> &'a Address {
    self.local_address
  }
}
