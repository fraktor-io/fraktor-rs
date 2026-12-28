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

//! Immutable value describing where an actor system listens.

use alloc::string::String;
use core::cmp::Ordering;

#[cfg(test)]
#[path = "address_test.rs"]
mod tests;

/// The protocol, system name, and optional host and port of an actor system.
///
/// Ordering compares those fields in that order. Strings use Pekko's UTF-16
/// ordering, and absent hosts and ports sort before present values.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Address {
  protocol: String,
  system: String,
  host: Option<String>,
  port: Option<u16>,
}

impl Address {
  /// Creates a local address without host or port.
  pub fn new(protocol: &str, system: &str) -> Self {
    Self::with_optional_host_port(protocol, system, None, None)
  }

  /// Creates an address with a host and port.
  pub fn with_host_port(protocol: &str, system: &str, host: &str, port: u16) -> Self {
    Self::with_optional_host_port(protocol, system, Some(host), Some(port))
  }

  /// Creates an address from optional host and port parts (`None` for Pekko `null`).
  pub fn with_optional_host_port(protocol: &str, system: &str, host: Option<&str>, port: Option<u16>) -> Self {
    let host = match host {
      | Some(host) => Some(String::from(host)),
      | None => None,
    };
    Self { protocol: String::from(protocol), system: String::from(system), host, port }
  }

  /// Returns the protocol, for example `pekko`.
  pub fn protocol(&self) -> &str {
    &self.protocol
  }

  /// Returns the actor system name.
  pub fn system(&self) -> &str {
    &self.system
  }

  /// Returns the optional host.
  pub fn host(&self) -> Option<&str> {
    self.host.as_deref()
  }

  /// Returns the port supplied when the address was constructed.
  pub fn port(&self) -> Option<u16> {
    self.port
  }

  /// Returns `true` when this address is locally scoped (no host).
  pub fn has_local_scope(&self) -> bool {
    self.host.is_none()
  }

  /// Returns `true` when this address has global scope (host is present).
  pub fn has_global_scope(&self) -> bool {
    self.host.is_some()
  }

  /// Reports whether the final host label contains an underscore.
  pub fn has_invalid_host_characters(&self) -> bool {
    match self.host() {
      | Some(host) => Self::invalid_host_suffix(host.as_bytes()),
      | None => false,
    }
  }

  fn invalid_host_suffix(host: &[u8]) -> bool {
    let mut end = host.len();
    while end != 0 {
      end -= 1;
      match host[end] {
        | b'.' => return false,
        | b'_' => return true,
        | _ => {},
      }
    }
    false
  }

  /// Checks that the host contains no characters a URI would reject.
  ///
  /// # Panics
  ///
  /// Panics when [`Self::has_invalid_host_characters`] holds. The message
  /// prints the host as Scala prints the `Option` the original formats.
  pub fn check_host_characters(&self) {
    if let Some(host) = self.host.as_deref().filter(|_| self.has_invalid_host_characters()) {
      panic!("requirement failed: Using invalid host characters 'Some({host})' in the Address is not allowed.");
    }
  }

  /// Constructs an address from an authority whose URI syntax has been checked.
  ///
  /// With user information and a port, the user information names the system.
  /// With neither, the authority host names the local system. An authority
  /// with only one of user information or port has no address.
  pub fn from_authority(protocol: &str, host: &str, user_info: Option<&str>, port: Option<u16>) -> Option<Self> {
    match (user_info, port) {
      | (None, None) => Some(Self::new(protocol, host)),
      | (Some(system), Some(port)) => Some(Self::with_host_port(protocol, system, host, port)),
      | _ => None,
    }
  }

  fn compare(&self, other: &Self) -> Ordering {
    match Self::compare_text(self.protocol.as_str(), other.protocol.as_str()) {
      | Ordering::Equal => {},
      | order => return order,
    }
    match Self::compare_text(self.system.as_str(), other.system.as_str()) {
      | Ordering::Equal => {},
      | order => return order,
    }
    match Self::compare_hosts(&self.host, &other.host) {
      | Ordering::Equal => self.port.cmp(&other.port),
      | order => order,
    }
  }

  fn compare_hosts(left: &Option<String>, right: &Option<String>) -> Ordering {
    match (left, right) {
      | (Some(left), Some(right)) => Self::compare_text(left.as_str(), right.as_str()),
      | (None, Some(_)) => Ordering::Less,
      | (Some(_), None) => Ordering::Greater,
      | (None, None) => Ordering::Equal,
    }
  }

  fn compare_text(left: &str, right: &str) -> Ordering {
    let mut left = left.encode_utf16();
    let mut right = right.encode_utf16();
    let mut order = Ordering::Equal;
    while matches!(order, Ordering::Equal) {
      order = match (left.next(), right.next()) {
        | (Some(left), Some(right)) => left.cmp(&right),
        | (None, Some(_)) => Ordering::Less,
        | (Some(_), None) => Ordering::Greater,
        | (None, None) => break,
      };
    }
    order
  }
}

impl PartialOrd for Address {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Address {
  fn cmp(&self, other: &Self) -> Ordering {
    self.compare(other)
  }
}
