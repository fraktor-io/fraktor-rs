// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The hostnames of the settings (`ArterySettings.scala:343-351`).

use alloc::{
  format,
  string::{String, ToString},
};
use core::net::Ipv6Addr;

/// A hostname as the configuration gives it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum HostnameSetting {
  /// `<getHostAddress>`: the address of this host.
  #[default]
  HostAddress,
  /// `<getHostName>`: the name of this host.
  HostName,
  /// A name or an address. An IPv6 address is in brackets.
  Given(String),
}

impl HostnameSetting {
  /// Reads the value of a `hostname` setting. An IPv6 address without brackets gets them.
  #[must_use]
  pub fn from_setting(value: &str) -> Self {
    match value {
      | "<getHostAddress>" => Self::HostAddress,
      | "<getHostName>" => Self::HostName,
      | address if is_ipv6(address) => Self::Given(format!("[{address}]")),
      | other => Self::Given(other.to_string()),
    }
  }

  /// The hostname on a host with the given `address` and `name`.
  #[must_use]
  pub fn resolve<'a>(&'a self, address: &'a str, name: &'a str) -> &'a str {
    match self {
      | Self::HostAddress => address,
      | Self::HostName => name,
      | Self::Given(given) => given,
    }
  }
}

/// `AsyncDnsResolver.isIpv6Address`: spaces around the address and a zone after `%` are allowed.
fn is_ipv6(value: &str) -> bool {
  let trimmed = value.trim();
  let address = match trimmed.split_once('%') {
    | Some((_, "")) => return false,
    | Some((address, _zone)) => address,
    | None => trimmed,
  };
  address.parse::<Ipv6Addr>().is_ok()
}
