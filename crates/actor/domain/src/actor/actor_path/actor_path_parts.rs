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

//! The parts of an actor path that tell which address its text carries.

use crate::actor::actor_path::ActorPathAddressDecision;

#[cfg(test)]
#[path = "actor_path_parts_test.rs"]
mod tests;

/// The parts of an actor path that decide about its address.
///
/// The uid is no part of it, because paths are equal whatever their uids are
/// (`ActorPath.scala:482-495`).
#[derive(Clone, Copy)]
pub struct ActorPathParts<'a> {
  /// The number of elements below the root.
  pub depth: usize,
  /// The name of the last element, or the name of the root when there is none.
  pub name: &'a str,
  /// The name of the root.
  pub root_name: &'a str,
  /// The protocol of the address of the root.
  pub protocol: &'a str,
  /// The system of the address of the root.
  pub system: &'a str,
  /// The host of the address of the root.
  pub host: Option<&'a str>,
  /// The port of the address of the root.
  pub port: Option<u16>,
}

impl ActorPathParts<'_> {
  /// Returns the path of the reference that ignores its messages, with the
  /// protocol of this port (`ActorRef.scala:513-518`).
  #[must_use]
  pub const fn ignore() -> Self {
    Self { depth: 1, name: "ignore", root_name: "/", protocol: "fraktor", system: "local", host: None, port: None }
  }

  /// Returns `true` for the path of the reference that ignores its messages
  /// (`ActorRef.scala:531-532`).
  #[must_use]
  pub fn is_ignore_path(&self) -> bool {
    let ignore = Self::ignore();
    self.depth == ignore.depth
      && self.name == ignore.name
      && self.root_name == ignore.root_name
      && self.protocol == ignore.protocol
      && self.system == ignore.system
      && self.host.is_none()
      && self.port.is_none()
  }

  /// Decides whether the text of this path keeps its address when another one
  /// is given (`ActorPath.scala:329-331, 415-424`).
  #[must_use]
  pub fn address_decision(&self) -> ActorPathAddressDecision {
    if self.is_ignore_path() || self.host.is_some() {
      ActorPathAddressDecision::KeepOwnAddress
    } else {
      ActorPathAddressDecision::ReplaceAddress
    }
  }
}
