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

//! Pure ring index and virtual-node factor judgments for consistent hashing.

#[cfg(test)]
#[path = "consistent_hash_ring_test.rs"]
mod tests;

/// Pure judgments of `org.apache.pekko.routing.ConsistentHash` and
/// `ConsistentHashingRoutingLogic`:
///
/// - `effective_virtual_nodes_factor`: resolves `0` to the system default
///   (`ConsistentHashing.scala:185`).
/// - `is_valid_virtual_nodes_factor`: checks `virtualNodesFactor >= 1`
///   (`ConsistentHash.scala:40`).
/// - `clockwise_index`: maps a binary-search position on the sorted ring of
///   length `ring_len` to the clockwise owner index, wrapping past the last
///   entry back to `0` (`ConsistentHash.scala:89-96`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ConsistentHashRing {
  default_virtual_nodes_factor: u32,
}

impl ConsistentHashRing {
  /// Default virtual nodes factor in Pekko `reference.conf`.
  pub const DEFAULT_VIRTUAL_NODES_FACTOR: u32 = 10;

  /// Creates ring judgments with the given default virtual-node factor.
  #[must_use]
  pub const fn new(default_virtual_nodes_factor: u32) -> Self {
    Self { default_virtual_nodes_factor }
  }

  /// Returns the default virtual-node factor.
  #[must_use]
  pub const fn default_virtual_nodes_factor(&self) -> u32 {
    self.default_virtual_nodes_factor
  }

  /// Resolves `configured`: `0` uses `default_virtual_nodes_factor`, any
  /// non-zero value is kept as-is.
  #[must_use]
  pub fn effective_virtual_nodes_factor(&self, configured: u32) -> u32 {
    if configured == 0 {
      self.default_virtual_nodes_factor
    } else {
      configured
    }
  }

  /// Returns whether `virtual_nodes_factor` satisfies Pekko's `>= 1`
  /// invariant.
  #[must_use]
  pub fn is_valid_virtual_nodes_factor(virtual_nodes_factor: u32) -> bool {
    virtual_nodes_factor >= 1
  }

  /// Maps a binary-search position (`Ok(pos)` or `Err(pos)`) on a sorted ring
  /// of `ring_len` entries to the clockwise ring index.
  ///
  /// Returns `None` when `ring_len == 0`. Otherwise returns `Some(pos)` when
  /// `pos < ring_len`, and wraps around to `Some(0)` when `pos >= ring_len`.
  #[must_use]
  pub fn clockwise_index(ring_len: usize, search_pos: usize) -> Option<usize> {
    if ring_len == 0 {
      None
    } else if search_pos < ring_len {
      Some(search_pos)
    } else {
      Some(0)
    }
  }
}
