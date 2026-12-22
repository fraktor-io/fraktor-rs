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

//! Event published when a remote system quarantines the local actor system
//! (`RemotingLifecycleEvent.scala`, `ArteryTransport.scala:591-599`).

use crate::kernel::control::UniqueAddress;

/// Published on the local system when an inbound `Quarantined` control message matches its
/// own [`UniqueAddress`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThisActorSystemQuarantinedEvent {
  local_address: UniqueAddress,
  remote_address: UniqueAddress,
}

impl ThisActorSystemQuarantinedEvent {
  /// Creates a `ThisActorSystemQuarantinedEvent` for `local_address` quarantined by `remote_address`.
  #[must_use]
  pub const fn new(local_address: UniqueAddress, remote_address: UniqueAddress) -> Self {
    Self { local_address, remote_address }
  }

  /// Unique address of the local actor system that was quarantined.
  #[must_use]
  pub const fn local_address(&self) -> &UniqueAddress {
    &self.local_address
  }

  /// Unique address of the remote actor system that quarantined this system.
  #[must_use]
  pub const fn remote_address(&self) -> &UniqueAddress {
    &self.remote_address
  }
}
