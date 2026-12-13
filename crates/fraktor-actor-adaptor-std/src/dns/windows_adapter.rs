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

use alloc::vec::Vec;
use core::net::SocketAddr;

#[cfg(test)]
#[path = "windows_adapter_test.rs"]
mod tests;

const DEFAULT_DNS_PORT: u16 = 53;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WindowsAdapter {
  up: bool,
  dns_servers: Vec<SocketAddr>,
}

impl WindowsAdapter {
  /// Constructs an adapter record with its operational-up flag and DNS server socket addresses.
  pub(super) fn new(up: bool, dns_servers: Vec<SocketAddr>) -> Self {
    Self { up, dns_servers }
  }

  /// Extracts deduplicated DNS server addresses from operational adapters in discovery order.
  ///
  /// Ports set to `0` are normalized to the standard DNS port `53`.
  pub(super) fn name_servers(adapters: &[Self]) -> Option<Vec<SocketAddr>> {
    let mut servers = Vec::new();
    for adapter in adapters {
      if !adapter.up {
        continue;
      }
      for &server in &adapter.dns_servers {
        let normalized = normalize_port(server);
        if !servers.contains(&normalized) {
          servers.push(normalized);
        }
      }
    }
    if servers.is_empty() {
      None
    } else {
      Some(servers)
    }
  }
}

fn normalize_port(mut addr: SocketAddr) -> SocketAddr {
  if addr.port() == 0 {
    addr.set_port(DEFAULT_DNS_PORT);
  }
  addr
}
