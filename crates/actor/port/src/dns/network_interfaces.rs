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

//! The network interfaces that the zone of an IPv6 address can name.

use alloc::vec::Vec;
use core::net::Ipv6Addr;

/// The network interfaces of the host that the resolver runs on.
///
/// Mirrors the lookup that `InetAddress.getByName` makes for the original `AsyncDnsResolver` when the zone of
/// a literal such as `fe80::1%eth0` is no number. An implementation that asks the real host lives outside
/// the kernel, which does not use `std`.
pub trait NetworkInterfaces: Send + Sync {
  /// Returns the IPv6 addresses of the interface called `name`, each with its scope id.
  ///
  /// The name is compared byte for byte. The result is empty when the host has no interface of that name, when
  /// the interface has no IPv6 address, and when the host cannot tell.
  fn ipv6_addresses(&self, name: &str) -> Vec<(Ipv6Addr, u32)>;
}
