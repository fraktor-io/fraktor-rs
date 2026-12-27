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
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A name server address parser.

use core::net::SocketAddr;

use fraktor_actor_port::dns::NameserverAddressError;

use fraktor_actor_port::dns;

#[cfg(test)]
#[path = "dns_settings_test.rs"]
mod tests;

/// Turns a name server address into a socket address.
///
/// Mirrors `org.apache.pekko.io.dns.DnsSettings.parseNameserverAddress`, which
/// builds an `InetSocketAddress` from a host and a port.
pub struct DnsSettings;

impl DnsSettings {
  /// Parses a name server address of the form `host` or `host:port`.
  ///
  /// See [`fraktor_actor_port::dns::parse_nameserver_address`] for the accepted
  /// address formats and parse errors.
  ///
  /// # Errors
  ///
  /// Returns [`NameserverAddressError`] when `text` contains a line terminator,
  /// its port is not a `u16`, or its host is not a numeric IP address.
  pub fn parse_nameserver_address(text: &str) -> Result<SocketAddr, NameserverAddressError> {
    dns::parse_nameserver_address(text)
  }
}
