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

//! Pure keep-or-rebuild judgment of the typed consistent hashing ring.

#[cfg(test)]
#[path = "hash_ring_update_test.rs"]
mod tests;

/// What a change of the routees does to the ring of the typed consistent
/// hashing routing logic.
///
/// Mirrors `RoutingLogics.ConsistentHashingLogic.routeesUpdated`
/// (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:111-116`),
/// which takes the paths that left off the ring and puts the new ones on it:
/// when no path left and none is new, the ring stays as it is, also when a
/// path now belongs to another actor reference.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HashRingUpdate {
  /// The paths on the ring are the paths of the updated routees.
  Keep,
  /// A path left or a new one came, so the ring is made of the updated paths.
  Rebuild,
}

impl HashRingUpdate {
  /// Compares the paths on the ring with the paths of the updated routees.
  ///
  /// Both are the keys of a map in ascending order, so that equal sets of
  /// paths are equal slices. The actor references do not take part.
  #[must_use]
  pub fn between<P: PartialEq>(current: &[P], updated: &[P]) -> Self {
    let common = Self::common_prefix_len(current, updated);
    if common == current.len() && common == updated.len() {
      Self::Keep
    } else {
      Self::Rebuild
    }
  }

  fn common_prefix_len<P: PartialEq>(current: &[P], updated: &[P]) -> usize {
    let mut index = 0;
    while index < current.len() && index < updated.len() && current[index] == updated[index] {
      index += 1;
    }
    index
  }
}
