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

//! Pure priority lookup and async-boundary classification for ordered attribute lists
//! (`Attributes.scala:86-92,126-145,331-347`).

use super::{AttributeEntry, AttributeKind};

/// Pure lookup operations over an ordered most-specific-first attribute slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttributeLookup;

impl AttributeLookup {
  /// Returns the most-specific (head-most) value identifier matching `kind`
  /// (`Attributes.scala:126-145`).
  #[must_use]
  pub fn resolve_most_specific(entries: &[AttributeEntry], kind: AttributeKind) -> Option<u32> {
    let mut i = 0;
    while i < entries.len() {
      if entries[i].kind == kind {
        return Some(entries[i].value_id);
      }
      i += 1;
    }
    None
  }

  /// Returns the least-specific (tail-most) value identifier matching `kind`
  /// (`Attributes.scala:331-347`).
  #[must_use]
  pub fn resolve_least_specific(entries: &[AttributeEntry], kind: AttributeKind) -> Option<u32> {
    let mut i = entries.len();
    while i > 0 {
      i -= 1;
      if entries[i].kind == kind {
        return Some(entries[i].value_id);
      }
    }
    None
  }

  /// Returns `true` if and only if any entry is `AsyncBoundary` or `Dispatcher`
  /// (`Attributes.scala:86-92`).
  #[must_use]
  pub fn is_async(entries: &[AttributeEntry]) -> bool {
    let mut i = 0;
    while i < entries.len() {
      let kind = entries[i].kind;
      if kind == AttributeKind::AsyncBoundary || kind == AttributeKind::Dispatcher {
        return true;
      }
      i += 1;
    }
    false
  }
}
