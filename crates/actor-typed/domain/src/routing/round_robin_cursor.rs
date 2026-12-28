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

//! Pure next-index judgments of the typed round robin routing logic.

#[cfg(test)]
#[path = "round_robin_cursor_test.rs"]
mod tests;

/// The position of the typed round robin routing logic in its sorted routees.
///
/// Mirrors `nextIdx` of `RoutingLogics.RoundRobinLogic`
/// (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:52-85`):
///
/// - `select` wraps past the last routee back to the first, returns the
///   selected index and moves past it (`RoutingLogic.scala:58-63`).
/// - `routees_updated` keeps the position on the routee that comes next when
///   the sorted routees change, by stepping back once when the first changed
///   index lies before the position (`RoutingLogic.scala:65-84`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct RoundRobinCursor {
  next_index: usize,
}

impl RoundRobinCursor {
  /// Creates a cursor at the first routee.
  #[must_use]
  pub const fn new() -> Self {
    Self { next_index: 0 }
  }

  /// Returns the index the next selection starts from, before wrapping.
  #[must_use]
  pub const fn next_index(&self) -> usize {
    self.next_index
  }

  /// Selects the index of the routee among `routee_count` routees, and moves
  /// past it.
  ///
  /// The caller selects only while it has at least one routee, as Pekko's pool
  /// stops and its group drops the message instead.
  pub fn select(&mut self, routee_count: usize) -> usize {
    if self.next_index >= routee_count {
      self.next_index = 0;
    }
    let selected = self.next_index;
    self.next_index = selected + 1;
    selected
  }

  /// Adjusts the position after the sorted routees changed from `current` to
  /// `updated`.
  ///
  /// Pekko compares the routees position by position up to the first that
  /// differs, and steps back once when that position lies before the cursor, so
  /// that removing an already selected routee does not skip the next one.
  pub fn routees_updated<R: PartialEq>(&mut self, current: &[R], updated: &[R]) {
    let first_diff_index = Self::first_diff_index(current, updated);
    if self.next_index > first_diff_index {
      self.next_index -= 1;
    }
  }

  fn first_diff_index<R: PartialEq>(current: &[R], updated: &[R]) -> usize {
    let mut index = 0;
    while index < current.len() && index < updated.len() && current[index] == updated[index] {
      index += 1;
    }
    index
  }
}
