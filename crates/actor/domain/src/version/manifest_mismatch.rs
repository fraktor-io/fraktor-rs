// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::vec::Vec;

#[cfg(test)]
#[path = "manifest_mismatch_test.rs"]
mod tests;

/// A set of related artifacts at different versions (`ManifestInfo.scala:73-97`).
pub struct ManifestMismatch<K, V> {
  /// The first occurrence of the highest related version.
  pub highest: V,
  /// The requested entries in manifest order.
  pub related: Vec<(K, V)>,
  /// The artifacts below the highest version in manifest order.
  pub updates: Vec<K>,
}

impl<K: Copy + PartialEq, V: Copy + Ord> ManifestMismatch<K, V> {
  /// Checks the manifest entries against the requested dependencies.
  /// Returns `None` for zero or one distinct related versions.
  #[must_use]
  pub fn check(dependencies: &[K], versions: &[(K, V)]) -> Option<Self> {
    let related = Self::related_entries(dependencies, versions);
    if related.is_empty() {
      return None;
    }
    let highest = Self::newest(&related);
    let updates = Self::older_artifacts(&related, highest);
    if updates.is_empty() {
      None
    } else {
      Some(Self { highest, related, updates })
    }
  }

  fn listed(dependencies: &[K], artifact: K) -> bool {
    let mut i = 0;
    while i < dependencies.len() {
      if dependencies[i] == artifact {
        return true;
      }
      i += 1;
    }
    false
  }

  fn related_entries(dependencies: &[K], versions: &[(K, V)]) -> Vec<(K, V)> {
    let mut related = Vec::new();
    let mut i = 0;
    while i < versions.len() {
      let entry = versions[i];
      if Self::listed(dependencies, entry.0) {
        related.push(entry);
      }
      i += 1;
    }
    related
  }

  fn newest(related: &[(K, V)]) -> V {
    let mut highest = related[0].1;
    let mut i = 1;
    while i < related.len() {
      let version = related[i].1;
      if version > highest {
        highest = version;
      }
      i += 1;
    }
    highest
  }

  fn older_artifacts(related: &[(K, V)], highest: V) -> Vec<K> {
    let mut updates = Vec::new();
    let mut i = 0;
    while i < related.len() {
      let entry = related[i];
      if entry.1 != highest {
        updates.push(entry.0);
      }
      i += 1;
    }
    updates
  }
}
