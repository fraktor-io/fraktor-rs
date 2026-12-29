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

//! The effect of removing a value from a single multi-map entry.

#[cfg(test)]
#[path = "mapping_removal_test.rs"]
mod tests;

/// The effect of `TypedMultiMap.removed` or `valueRemoved` on one key.
///
/// Both operations preserve a key with an explicitly empty set and drop a
/// key when its last value is removed (Pekko v2.0.0, `TypedMultiMap.scala:71-77,87-100`).
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum MappingRemoval {
  /// The key or value is absent.
  Unchanged,
  /// The requested value is the only mapping for this key.
  RemoveKey,
  /// Other values remain under this key.
  RemoveValue,
}

impl MappingRemoval {
  /// Decides from the set size and membership of the requested value.
  /// `None` denotes an absent key. An empty set can never contain the value.
  #[must_use]
  pub const fn decide(entry: Option<(usize, bool)>) -> Self {
    match entry {
      | None | Some((0, _) | (_, false)) => Self::Unchanged,
      | Some((1, true)) => Self::RemoveKey,
      | Some((_, true)) => Self::RemoveValue,
    }
  }
}
