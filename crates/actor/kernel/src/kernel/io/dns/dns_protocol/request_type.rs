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

//! Which records of a name are asked for.

/// The records that a [`Resolve`](super::Resolve) asks for.
///
/// Mirrors `DnsProtocol.RequestType` with its cases `Ip` and `Srv`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RequestType {
  /// Addresses of the name.
  Ip {
    /// Whether IPv4 addresses are asked for.
    ipv4: bool,
    /// Whether IPv6 addresses are asked for.
    ipv6: bool,
  },
  /// Service locations of the name.
  Srv,
}
