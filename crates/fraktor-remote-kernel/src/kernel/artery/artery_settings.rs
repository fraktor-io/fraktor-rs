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

//! Validated Artery transport settings and their `advanced` section (`ArterySettings.scala`).

mod advanced_settings;

pub use advanced_settings::AdvancedSettings;

/// Validated settings for the Artery transport (`ArterySettings`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArterySettings {
  advanced: AdvancedSettings,
}

impl ArterySettings {
  /// Constructs `ArterySettings` from validated advanced settings.
  #[must_use]
  pub const fn new(advanced: AdvancedSettings) -> Self {
    Self { advanced }
  }

  /// Constructs `ArterySettings` with the given `pekko.remote.artery.advanced.tcp-magic` values.
  ///
  /// # Panics
  ///
  /// Panics on the invalid values rejected by [`AdvancedSettings::from_tcp_magic_strings`].
  #[must_use]
  pub fn from_tcp_magic_strings(values: &[&str]) -> Self {
    Self { advanced: AdvancedSettings::from_tcp_magic_strings(values) }
  }

  /// Validated `pekko.remote.artery.advanced` settings.
  #[must_use]
  pub const fn advanced(&self) -> &AdvancedSettings {
    &self.advanced
  }
}
