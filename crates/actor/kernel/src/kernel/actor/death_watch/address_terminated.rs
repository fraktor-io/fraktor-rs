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

//! The message that says that a whole remote node is gone.

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::dead_letter::DeadLetterSuppression;

/// Tells a watcher that the node at an address is dead.
///
/// Mirrors Pekko's internal `AddressTerminated` (`actor/Actor.scala:134-146`). The
/// [`AddressTerminatedTopic`](crate::kernel::event::AddressTerminatedTopic) sends it. The
/// watcher handles it itself and turns it into one
/// [`Terminated`](crate::kernel::actor::Terminated) for each actor it watches there.
pub(crate) struct AddressTerminated {
  address: Address,
}

impl AddressTerminated {
  pub(crate) const fn new(address: Address) -> Self {
    Self { address }
  }

  /// Returns the address of the dead node.
  pub(crate) const fn address(&self) -> &Address {
    &self.address
  }
}

impl DeadLetterSuppression for AddressTerminated {}
