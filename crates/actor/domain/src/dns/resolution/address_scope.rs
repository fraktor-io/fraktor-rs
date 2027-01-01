// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which addresses of an interface lend their scope id to a literal.

#[cfg(test)]
#[path = "address_scope_test.rs"]
mod tests;

/// How far an IPv6 address reaches, as far as a named zone tells addresses apart.
///
/// Mirrors the "given address type (e.g. link-local or site-local)" in the documentation of
/// `java.net.Inet6Address`, which `InetAddress.getByName` follows for a zone that names a
/// network interface.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddressScope {
  /// `fe80::/10`.
  LinkLocal,
  /// `fec0::/10`.
  SiteLocal,
  /// Every other address, also a loopback, a unique local or a multicast address.
  Other,
}

impl AddressScope {
  /// Returns the scope of an address in network byte order.
  #[must_use]
  pub const fn of(address: [u8; 16]) -> Self {
    match (address[0], address[1]) {
      | (0xfe, 0x80..=0xbf) => Self::LinkLocal,
      | (0xfe, 0xc0..) => Self::SiteLocal,
      | _ => Self::Other,
    }
  }

  /// Returns whether an address of this scope takes the scope id of an interface that has an address of the
  /// scope `of_interface`. A link-local or a site-local address needs one of its own scope.
  #[must_use]
  pub const fn takes_scope_id_of(self, of_interface: Self) -> bool {
    match self {
      | Self::LinkLocal => matches!(of_interface, Self::LinkLocal),
      | Self::SiteLocal => matches!(of_interface, Self::SiteLocal),
      | Self::Other => true,
    }
  }
}
