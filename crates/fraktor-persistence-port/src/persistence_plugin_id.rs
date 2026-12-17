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

//! Normalized identifier for looking up registered persistence plugins.

use alloc::string::String;
use core::fmt;

/// Type-safe, normalized identifier for a persistence plugin.
///
/// Leading and trailing ASCII whitespace is trimmed and ASCII letters are normalized to
/// lowercase so lookup keys compare consistently without HOCON classloading.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistencePluginId {
  normalized: String,
}

impl PersistencePluginId {
  /// Normalizes and validates `raw` into a [`PersistencePluginId`].
  ///
  /// Returns `None` if the trimmed identifier is empty, contains internal whitespace, or
  /// contains control characters.
  #[must_use]
  pub fn new(raw: impl AsRef<str>) -> Option<Self> {
    let trimmed = raw.as_ref().trim();
    if trimmed.is_empty() || trimmed.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
      return None;
    }
    Some(Self { normalized: trimmed.to_ascii_lowercase() })
  }

  /// Returns the normalized plugin identifier string.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.normalized
  }
}

impl AsRef<str> for PersistencePluginId {
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

impl fmt::Display for PersistencePluginId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.normalized)
  }
}
