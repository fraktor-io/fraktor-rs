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

//! The serialization round trip of stream references
//! (`StreamRefResolverImpl.scala:28-44`).

#[cfg(test)]
#[path = "stream_ref_resolver_test.rs"]
mod tests;

use alloc::{
  format,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::actor::actor_path::{ActorPath, RootActorPath};

/// Turns the partner path of a `SourceRef` or `SinkRef` into a string and
/// back.
///
/// Serialization follows Pekko: the partner path with this system's default
/// address filled in for a path without a host, plus the uid fragment.
/// Resolution parses the string back to the partner's [`ActorPath`], keeping
/// a foreign address. Binding that path to a live reference is the actor
/// provider's job (`resolveActorRef`), outside this `no_std` kernel.
#[derive(Clone, Debug)]
pub struct StreamRefResolver {
  default_root: RootActorPath,
}

impl StreamRefResolver {
  /// Returns a resolver whose default address is the address of
  /// `default_root`, the root path of the local system.
  #[must_use]
  pub const fn new(default_root: RootActorPath) -> Self {
    Self { default_root }
  }

  /// Serializes `partner`, as `toSerializationFormatWithAddress` does.
  #[must_use]
  pub fn to_serialization_format(&self, partner: &ActorPath) -> String {
    // `to_serialization_format` is the `Display` form plus `#<uid>` when the uid is defined.
    let full = partner.to_serialization_format();
    let uid_fragment = &full[partner.to_string().len()..];
    format!("{}{uid_fragment}", partner.to_string_with_address(self.default_root.address()))
  }

  /// Parses a string from [`Self::to_serialization_format`] back to the
  /// partner path, or `None` when it is not an actor path.
  #[must_use]
  pub fn resolve(&self, serialized: &str) -> Option<ActorPath> {
    ActorPath::from_string(serialized)
  }
}
