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

//! Pure first-wins lookup operations over a [`Props`](crate::props::Props) chain
//! (`Props.scala:102-145`).

use crate::props::PropsEntryKind;

/// Pure chain lookup operations extracted for formal verification in Lean 4.
///
/// Mirrors Pekko `Props.firstOrElse`, `Props.allOf`, and `EmptyProps`
/// termination semantics: the chain is ordered head-first (most recently
/// prepended node at index `0`), and the first matching node wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PropsLookup;

impl PropsLookup {
  /// Dispatcher code for `DispatcherSelector::Default`.
  pub const DISPATCHER_DEFAULT: u8 = 1;
  /// Dispatcher code for `DispatcherSelector::FromConfig`.
  pub const DISPATCHER_FROM_CONFIG: u8 = 3;
  /// Dispatcher code meaning "not a dispatcher node" (skipped during lookup).
  pub const DISPATCHER_NONE: u8 = 0;
  /// Dispatcher code for `DispatcherSelector::SameAsParent`.
  pub const DISPATCHER_SAME_AS_PARENT: u8 = 2;

  /// Returns the head-most index in `kinds` matching `target`, or `None` when
  /// the chain is empty or contains no matching node (`Props.firstOrElse`).
  #[must_use]
  pub fn first_index_of(kinds: &[PropsEntryKind], target: PropsEntryKind) -> Option<usize> {
    let mut i = 0;
    while i < kinds.len() {
      if kinds[i] == target {
        return Some(i);
      }
      i += 1;
    }
    None
  }

  /// Counts all entries in `kinds` matching `target` (`Props.allOf` cardinality).
  #[must_use]
  pub fn count_of(kinds: &[PropsEntryKind], target: PropsEntryKind) -> usize {
    let mut i = 0;
    let mut count = 0;
    while i < kinds.len() {
      if kinds[i] == target {
        count += 1;
      }
      i += 1;
    }
    count
  }

  /// Resolves the effective dispatcher code from a head-first slice of node
  /// dispatcher codes (`0` = non-dispatcher, `1` = `Default`,
  /// `2` = `SameAsParent`, `3` = `FromConfig`), falling back to
  /// [`Self::DISPATCHER_DEFAULT`] when the chain reaches `EmptyProps` without
  /// finding a dispatcher selector.
  #[must_use]
  pub fn resolve_dispatcher_code(codes: &[u8]) -> u8 {
    let mut i = 0;
    while i < codes.len() {
      let code = codes[i];
      if code != Self::DISPATCHER_NONE {
        return code;
      }
      i += 1;
    }
    Self::DISPATCHER_DEFAULT
  }
}
