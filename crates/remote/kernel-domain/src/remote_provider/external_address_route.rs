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

//! At which address another system sees this one.

/// The address of this system for a peer (`getExternalAddressFor`, `RemoteActorRefProvider.scala:654-662`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalAddressRoute {
  /// The address without a host, for the system itself.
  Local,
  /// The one that the transport uses for the peer.
  OfTransport,
  /// The peer cannot reach this system.
  Unreachable,
}

impl ExternalAddressRoute {
  /// Finds the address for a peer. `is_known_to_transport` counts only for an address with a host and a port.
  #[must_use]
  pub const fn decide(is_own: bool, has_host: bool, has_port: bool, is_known_to_transport: bool) -> Self {
    if is_own {
      Self::Local
    } else if has_host && has_port && is_known_to_transport {
      Self::OfTransport
    } else {
      Self::Unreachable
    }
  }
}
