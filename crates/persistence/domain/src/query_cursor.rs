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

//! Read-side demand and page decisions, independent of recovery replay.

/// The outstanding work of a single subscription. Only a fetch accepts a reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryCursor {
  /// Await downstream demand.
  Idle,
  /// Await the page requested in this generation.
  Fetching(u64),
  /// Demand can be satisfied from the current page.
  EmitBuffered,
  /// Keep the pull outstanding until refresh.
  WaitingPoll,
  /// End of the query.
  Completed,
  /// Downstream detached.
  Cancelled,
  /// The plugin failed or exceeded its limit.
  Failed,
}

impl QueryCursor {
  /// A pull or refresh reuses buffered elements before starting another read.
  #[must_use]
  pub const fn on_pull(self, buffered: usize, generation: u64) -> Self {
    match self {
      | Self::Idle | Self::WaitingPoll if buffered == 0 => Self::Fetching(generation),
      | Self::Idle | Self::WaitingPoll => Self::EmitBuffered,
      | other => other,
    }
  }

  /// Minimum valid fetch size.
  #[must_use]
  pub const fn limit(size: usize) -> usize {
    if size == 0 {
      1
    } else {
      size
    }
  }

  /// Checks whether the outstanding pull owns this wake.
  #[must_use]
  pub const fn accepts(self, generation: u64) -> bool {
    matches!(self, Self::Fetching(active) if active == generation)
  }

  /// Classifies the returned page without committing any resume token.
  #[must_use]
  pub const fn on_page_received(self, generation: u64, rows: usize, limit: usize, live: bool) -> Self {
    if !self.accepts(generation) {
      self
    } else if rows > limit {
      Self::Failed
    } else if rows != 0 {
      Self::EmitBuffered
    } else if live {
      Self::WaitingPoll
    } else {
      Self::Completed
    }
  }

  /// A successful push consumes one pull and commits exactly that element.
  #[must_use]
  pub const fn on_deliver(self, delivered: u64, upper: bool) -> (Self, u64) {
    match self {
      | Self::EmitBuffered => (if upper { Self::Completed } else { Self::Idle }, delivered.saturating_add(1)),
      | other => (other, delivered),
    }
  }

  /// A finite query reads on without demand once its rows are gone, since only an
  /// empty page tells that it has ended. A live query waits for the next pull.
  #[must_use]
  pub const fn reads_ahead(self, buffered: usize, live: bool) -> bool {
    matches!(self, Self::Idle) && buffered == 0 && !live
  }

  /// Upper sequence number of the next read. A finite query never passes the highest
  /// number its journal has reported. A live query keeps the bound of its caller.
  #[must_use]
  pub const fn upper_bound(to: u64, highest: u64, live: bool) -> u64 {
    if live || to <= highest {
      to
    } else {
      highest
    }
  }

  /// A finite query takes its upper offset from its first page only. Offsets of a plugin
  /// need not be comparable, so later pages cannot be used to lower or raise it.
  #[must_use]
  pub const fn captures_bound(captured: bool, live: bool) -> bool {
    !captured && !live
  }

  /// Inclusive sequence range check for a row returned by an identifier query.
  #[must_use]
  pub const fn in_range(next: u64, row: u64, end: u64) -> bool {
    next <= row && row <= end && row != 0
  }

  /// Next sequence number after a row, and whether that row is the last one of the query.
  #[must_use]
  pub const fn after_row(row: u64, end: u64) -> (u64, bool) {
    (row.saturating_add(1), row == end)
  }

  /// A page with rows must report the position that bounds them.
  #[must_use]
  pub const fn reports_bound(rows: usize, positioned: bool) -> bool {
    rows == 0 || positioned
  }

  /// Exclusive resume requires a position. Only opaque tokens rely on plugin ordering.
  /// No row may lie beyond the upper offset of the query.
  #[must_use]
  pub const fn advances(initial: bool, positioned: bool, greater: bool, opaque_changed: bool, beyond: bool) -> bool {
    positioned && !beyond && (initial || greater || opaque_changed)
  }
}
