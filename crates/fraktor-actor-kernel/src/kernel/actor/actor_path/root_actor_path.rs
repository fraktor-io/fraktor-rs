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

//! The root of the actor hierarchy, carrying the address and the leading name.

use crate::kernel::actor::address::AddressDisplay;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::fmt;

use crate::kernel::actor::actor_path::actor_path_value::ActorPath;
use fraktor_actor_kernel_domain::actor::Address;

#[cfg(test)]
#[path = "root_actor_path_test.rs"]
mod tests;

/// The root actor path of an actor system.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RootActorPath {
  address: Address,
  name: String,
}

impl RootActorPath {
  /// Creates a root path for `address` with the default name `/`.
  pub fn new(address: Address) -> Self {
    Self { address, name: "/".to_string() }
  }

  /// Creates a root path with an explicit name.
  ///
  /// # Panics
  ///
  /// Panics when `name` contains the path separator `/` after its first
  /// character, or the fragment separator `#`.
  pub fn with_name(address: Address, name: &str) -> Self {
    assert!(
      !name.chars().skip(1).any(|c| c == '/'),
      "requirement failed: / may only exist at the beginning of the root actors name, it is a path separator and is \
       not legal in ActorPath names: [{name}]"
    );
    assert!(
      !name.contains('#'),
      "requirement failed: # is a fragment separator and is not legal in ActorPath names: [{name}]"
    );
    Self { address, name: name.to_string() }
  }

  /// Returns the address of this actor system.
  pub fn address(&self) -> &Address {
    &self.address
  }

  /// Returns the root name, which is `/` by default.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns a child path.
  ///
  /// # Panics
  ///
  /// Panics when `child` contains `'/'` or `'#'`.
  pub fn with_child(&self, child: &str) -> ActorPath {
    ActorPath::new(self.clone(), Vec::new()).with_child(child)
  }

  /// Returns the path without its address, which is `/` for the root.
  pub fn to_string_without_address(&self) -> String {
    "/".to_string()
  }

  /// Returns this root path, replacing the address with `address` unless it
  /// already carries a host.
  pub fn to_string_with_address(&self, address: &Address) -> String {
    if self.address.host().is_some() {
      self.to_string()
    } else {
      format!("{}{}", AddressDisplay::new(address), self.name)
    }
  }
}

impl fmt::Display for RootActorPath {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}{}", AddressDisplay::new(&self.address), self.name)
  }
}
