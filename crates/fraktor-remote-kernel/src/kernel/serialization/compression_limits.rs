// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Configured entry limits for Artery compression table advertisements
//! (`ArteryMessageSerializer.scala:62-70`).

/// Entry count limits applied when decoding `CompressionTableAdvertisement` messages.
///
/// A limit of `0` disables the upper-bound check, matching Pekko's `"off"` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionLimits {
  max_actor_ref_entries: usize,
  max_class_manifest_entries: usize,
}

impl CompressionLimits {
  /// Default maximum entries from Pekko's `reference.conf` (`actor-refs.max` and `manifests.max`).
  pub const DEFAULT_MAX_ENTRIES: usize = 16_384;

  /// Creates compression limits for actor-ref and class-manifest tables.
  #[must_use]
  pub const fn new(max_actor_ref_entries: usize, max_class_manifest_entries: usize) -> Self {
    Self { max_actor_ref_entries, max_class_manifest_entries }
  }

  /// Maximum entries accepted in an `ActorRefCompressionAdvertisement` (`0` disables the check).
  #[must_use]
  pub const fn max_actor_ref_entries(self) -> usize {
    self.max_actor_ref_entries
  }

  /// Maximum entries accepted in a `ClassManifestCompressionAdvertisement` (`0` disables the
  /// check).
  #[must_use]
  pub const fn max_class_manifest_entries(self) -> usize {
    self.max_class_manifest_entries
  }
}

impl Default for CompressionLimits {
  fn default() -> Self {
    Self::new(Self::DEFAULT_MAX_ENTRIES, Self::DEFAULT_MAX_ENTRIES)
  }
}
