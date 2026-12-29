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

//! Whether the artifacts of one product have the same version.

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};

use super::Version;

/// Checks the versions of artifacts that belong together.
///
/// Mirrors the companion object of `org.apache.pekko.util.ManifestInfo`
/// (`ManifestInfo.scala:36-98`). The class beside it reads the versions out of
/// the `META-INF/MANIFEST.MF` of the jar files on the class path. A Rust binary
/// has no class path, so the caller names the versions.
#[derive(Debug)]
pub struct ManifestInfo;

impl ManifestInfo {
  /// Returns what to tell the user when the artifacts of `product_name` that
  /// `dependencies` lists do not all have the same version in `versions`, and
  /// `None` when they do.
  ///
  /// The message names the artifacts to update in the order of `versions`,
  /// which holds each artifact once. An artifact that `dependencies` does not
  /// list is left out.
  ///
  /// Mirrors `ManifestInfo.checkSameVersion` (`ManifestInfo.scala:73-97`).
  #[must_use]
  pub fn check_same_version(product_name: &str, dependencies: &[&str], versions: &[(&str, Version)]) -> Option<String> {
    let found: Vec<_> = versions.iter().filter(|(artifact, _)| dependencies.contains(artifact)).collect();
    let mut by_version: BTreeMap<&Version, Vec<&str>> = BTreeMap::new();
    for (artifact, version) in &found {
      by_version.entry(version).or_default().push(artifact);
    }
    if by_version.len() < 2 {
      return None;
    }
    let (&highest, _) = by_version.last_key_value()?;
    let to_be_updated: Vec<&str> =
      found.iter().filter(|(_, version)| version != highest).map(|(artifact, _)| *artifact).collect();
    let to_be_updated = to_be_updated.join(", ");
    let grouped: Vec<String> = by_version
      .iter_mut()
      .map(|(version, artifacts)| {
        artifacts.sort_unstable();
        format!("({version}, [{}])", artifacts.join(", "))
      })
      .collect();
    let grouped = grouped.join(", ");
    Some(format!(
      "You are using version {highest} of {product_name}, but it appears you (perhaps indirectly) also depend on \
       older versions of related artifacts. You can solve this by adding an explicit dependency on version {highest} \
       of the [{to_be_updated}] artifacts to your project. Here's a complete collection of detected artifacts: \
       {grouped}. See also: \
       https://pekko.apache.org/docs/pekko/current/common/binary-compatibility-rules.html#mixed-versioning-is-not-allowed"
    ))
  }
}
