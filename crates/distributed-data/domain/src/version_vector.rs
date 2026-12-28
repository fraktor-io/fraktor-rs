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

//! Version vectors, which tell whether one history contains another.

mod version;
mod version_counter;
mod version_ordering;

pub use version::Version;
pub use version_counter::VersionCounter;
pub use version_ordering::VersionOrdering;

use crate::join_map::JoinMap;

/// The latest version of every node that wrote (`VersionVector.scala:114-412`).
///
/// A node without a version has not written, which counts as less than every version. The versions are
/// sorted by node in one buffer. Pekko has a second representation for a vector with one node, which
/// no caller can tell apart.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VersionVector<N> {
  versions: JoinMap<N, Version>,
}

impl<N> VersionVector<N> {
  /// The vector of a history without a write.
  #[must_use]
  pub const fn new() -> Self {
    Self { versions: JoinMap::new() }
  }

  /// How many nodes have a version.
  #[must_use]
  pub const fn len(&self) -> usize {
    self.versions.len()
  }

  /// Whether no node has a version.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.versions.len() == 0
  }

  /// The nodes and their versions, in the order of the nodes.
  pub fn iter(&self) -> impl Iterator<Item = (&N, Version)> {
    self.versions.iter().map(|(node, version)| (node, *version))
  }

  /// The nodes that wrote, in their order (`VersionVector.scala:392-393`).
  pub fn modified_by_nodes(&self) -> impl Iterator<Item = &N> {
    self.versions.iter().map(|(node, _)| node)
  }
}

impl<N> Default for VersionVector<N> {
  fn default() -> Self {
    Self::new()
  }
}

impl<N: Ord + Clone> VersionVector<N> {
  /// Records a write of `node` with a version that the caller took from its [`VersionCounter`]
  /// (`VersionVector.scala:351-354`).
  ///
  /// The version replaces the one of the node, also a higher one. A process has one counter, so the version
  /// is higher than each one that it handed out before.
  pub fn increment(&mut self, node: N, version: Version) {
    self.versions.put(node, version);
  }

  /// The version of `node`, or `None` if it has not written.
  #[must_use]
  pub fn version_at(&self, node: &N) -> Option<Version> {
    self.versions.get(node)
  }

  /// Whether `node` wrote. A vector that contains a removed node needs pruning
  /// (`VersionVector.scala:395-396`).
  #[must_use]
  pub fn contains(&self, node: &N) -> bool {
    self.versions.get(node).is_some()
  }

  /// How the history of `self` relates to the one of `that` (`VersionVector.scala:249-261`).
  #[must_use]
  pub fn compare(&self, that: &Self) -> VersionOrdering {
    let (below, above) = self.versions.differences(&that.versions);
    VersionOrdering::from_differences(below, above)
  }

  /// Whether `that` contains the history of `self` and more.
  #[must_use]
  pub fn is_before(&self, that: &Self) -> bool {
    matches!(self.compare(that), VersionOrdering::Before)
  }

  /// Whether `self` contains the history of `that` and more.
  #[must_use]
  pub fn is_after(&self, that: &Self) -> bool {
    matches!(self.compare(that), VersionOrdering::After)
  }

  /// Whether both have the same history.
  #[must_use]
  pub fn is_same(&self, that: &Self) -> bool {
    matches!(self.compare(that), VersionOrdering::Same)
  }

  /// Whether each of both has a write that the other one lacks.
  #[must_use]
  pub fn is_concurrent(&self, that: &Self) -> bool {
    matches!(self.compare(that), VersionOrdering::Concurrent)
  }

  /// Keeps the highest version of every node, and answers whether `self` changed
  /// (`VersionVector.scala:307-319`, `:370-390`).
  ///
  /// Pekko starts with the vector that has more than one node and adds what is above 0 in the other one. So
  /// a version of 0 or less, which no counter hands out before it wraps, is lost if only the other vector has
  /// that node. A vector with one node starts with an empty `that` in the same way
  /// (`VersionVector.scala:312-317`), while a larger one stays as it is (`:371`).
  pub fn merge(&mut self, that: &Self) -> bool {
    let (mine, theirs) = (self.versions.len(), that.versions.len());
    if theirs == 0 {
      return mine == 1 && self.versions.forget_unknown(&that.versions, Version::ZERO);
    }
    if theirs == 1 && mine > 1 && that.versions.is_unknown(0, &self.versions, Version::ZERO) {
      return false;
    }
    let forgot = theirs > 1 && self.versions.forget_unknown(&that.versions, Version::ZERO);
    let raised = self.versions.merge(&that.versions);
    forgot || raised
  }

  /// Forgets a removed node and records a write of the node that takes over its history
  /// (`VersionVector.scala:398-399`).
  pub fn prune(&mut self, removed_node: &N, collapse_into: N, version: Version) {
    self.versions.remove(removed_node);
    self.versions.put(collapse_into, version);
  }

  /// Forgets a removed node, and answers whether `self` changed (`VersionVector.scala:401-403`).
  pub fn pruning_cleanup(&mut self, removed_node: &N) -> bool {
    self.versions.remove(removed_node)
  }
}

/// The last version of a node counts, as in the constructor of `VersionVector.scala:43-47`.
impl<N: Ord + Clone> FromIterator<(N, Version)> for VersionVector<N> {
  fn from_iter<I: IntoIterator<Item = (N, Version)>>(versions: I) -> Self {
    let mut vector = Self::new();
    for (node, version) in versions {
      vector.increment(node, version);
    }
    vector
  }
}
