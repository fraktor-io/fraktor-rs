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

//! Paged replay cursor over a fixed inclusive sequence range using stable raw offsets.

use alloc::{string::String, vec::Vec};

use fraktor_persistence_port::journal::{JournalRecord, ReplayFailure, ReplayRead, ReplayResult};

/// Tracks a fixed inclusive replay range across bounded [`ReplayRead`] pages.
///
/// Charges raw rows before deletion filtering and event adaptation, continues at the
/// next raw offset even after reaching `to_sequence_nr`, closes on empty success or
/// exhausted budget, rejects stale attempts, and requires a matching batch
/// acknowledgement before issuing the next page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayPager {
  persistence_id: String,
  session_id: u64,
  batch_id: u64,
  from_sequence_nr: u64,
  to_sequence_nr: u64,
  raw_offset: u64,
  remaining_budget: u64,
  page_size: u64,
  awaiting_ack: bool,
  closed: bool,
}

impl ReplayPager {
  /// Constructs a pager for `[from_sequence_nr, to_sequence_nr]` with at most `max_rows` raw rows.
  #[must_use]
  pub fn new(
    persistence_id: String,
    session_id: u64,
    batch_id: u64,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max_rows: u64,
    page_size: u64,
  ) -> Self {
    let closed = from_sequence_nr > to_sequence_nr || max_rows == 0 || page_size == 0;
    Self {
      persistence_id,
      session_id,
      batch_id,
      from_sequence_nr,
      to_sequence_nr,
      raw_offset: 0,
      remaining_budget: max_rows,
      page_size,
      awaiting_ack: false,
      closed,
    }
  }

  /// Returns `true` when the replay range is exhausted, failed, or empty.
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }

  /// Returns `true` when the pager is waiting for [`Self::ack_batch`] before issuing another page.
  #[must_use]
  pub const fn is_awaiting_ack(&self) -> bool {
    self.awaiting_ack
  }

  /// Returns the current raw row offset within the fixed range.
  #[must_use]
  pub const fn raw_offset(&self) -> u64 {
    self.raw_offset
  }

  /// Returns the remaining raw row budget for this batch.
  #[must_use]
  pub const fn remaining_budget(&self) -> u64 {
    self.remaining_budget
  }

  /// Returns the next bounded [`ReplayRead`] request, or `None` if closed or awaiting acknowledgement.
  #[must_use]
  pub fn next_read(&self) -> Option<ReplayRead<'_>> {
    if self.closed || self.awaiting_ack {
      return None;
    }
    Some(ReplayRead {
      persistence_id: &self.persistence_id,
      session_id: self.session_id,
      batch_id: self.batch_id,
      from_sequence_nr: self.from_sequence_nr,
      to_sequence_nr: self.to_sequence_nr,
      raw_offset: self.raw_offset,
      max: self.page_size.min(self.remaining_budget),
    })
  }

  /// Processes a page result for `(session_id, batch_id)`.
  ///
  /// Returns `None` if the attempt is stale, the pager is closed, or a previous page is still
  /// unacknowledged. Charges raw rows before deletion filtering or event adaptation.
  pub fn accept_page(
    &mut self,
    session_id: u64,
    batch_id: u64,
    result: ReplayResult,
  ) -> Option<Result<Vec<JournalRecord>, ReplayFailure>> {
    if self.closed || self.awaiting_ack || session_id != self.session_id || batch_id != self.batch_id {
      return None;
    }
    match result {
      | Ok(rows) => {
        let raw_count = rows.len() as u64;
        self.raw_offset = self.raw_offset.saturating_add(raw_count);
        self.remaining_budget = self.remaining_budget.saturating_sub(raw_count);
        if raw_count == 0 || self.remaining_budget == 0 {
          self.closed = true;
        } else {
          self.awaiting_ack = true;
        }
        Some(Ok(rows))
      },
      | Err(failure) => {
        let raw_count = failure.prefix.len() as u64;
        self.raw_offset = self.raw_offset.saturating_add(raw_count);
        self.remaining_budget = self.remaining_budget.saturating_sub(raw_count);
        self.closed = true;
        Some(Err(failure))
      },
    }
  }

  /// Acknowledges the last delivered page so the pager may emit the next [`ReplayRead`].
  ///
  /// Returns `false` if `(session_id, batch_id)` does not match or no page is awaiting acknowledgement.
  pub const fn ack_batch(&mut self, session_id: u64, batch_id: u64) -> bool {
    if self.awaiting_ack && session_id == self.session_id && batch_id == self.batch_id {
      self.awaiting_ack = false;
      true
    } else {
      false
    }
  }
}
