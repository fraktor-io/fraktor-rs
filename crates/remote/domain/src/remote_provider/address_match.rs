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

//! What the address of a path means to this system.

/// Whether an address is one of this system, or whether a remote reference can carry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressMatch {
  /// The system is reached at the address (`hasAddress`, `RemoteActorRefProvider.scala:681-682`).
  Own,
  /// A remote reference takes the address.
  Reachable,
  /// The transport or the constructor of the remote reference refuses the address.
  Refused,
}

impl AddressMatch {
  /// Judges an address.
  ///
  /// `is_known_to_transport` says whether the transport named the local address to use for it, `has_host` whether
  /// it is more than the name of a system (`RemoteActorRefProvider.scala:730-731`), and `is_protocol_accepted` whether the
  /// settings accept its protocol (`:733-746`).
  #[must_use]
  pub const fn decide(is_own: bool, is_known_to_transport: bool, has_host: bool, is_protocol_accepted: bool) -> Self {
    if is_own {
      Self::Own
    } else if is_known_to_transport && has_host && is_protocol_accepted {
      Self::Reachable
    } else {
      Self::Refused
    }
  }
}
