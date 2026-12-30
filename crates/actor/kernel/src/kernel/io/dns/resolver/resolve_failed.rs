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

//! The error of a name that could not be resolved.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::net::SocketAddr;

/// The reason why the askers for a name get a failure.
///
/// Mirrors `AsyncDnsResolver.ResolveFailedException`. It is also the failure of an IPv6 address whose zone
/// is the name of a network interface, which the kernel cannot look up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveFailed {
  message: String,
}

impl ResolveFailed {
  /// Every name server was asked for `name`, and the last one failed too.
  pub(super) fn with_name_servers(name: &str, name_servers: &[SocketAddr]) -> Self {
    let name_servers: Vec<String> = name_servers.iter().map(ToString::to_string).collect();
    Self { message: format!("Failed to resolve {name} with nameservers [{}]", name_servers.join(", ")) }
  }

  /// The zone of the address `name` is no number, so no name server is asked.
  pub(super) fn named_zone(name: &str) -> Self {
    Self { message: format!("Failed to resolve {name}: its zone is not a number") }
  }
}

impl fmt::Display for ResolveFailed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for ResolveFailed {}
