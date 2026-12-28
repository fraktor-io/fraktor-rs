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

//! Replay in batches of sequence numbers (`AsyncWriteJournal.scala:155-224, 378-418`).

use alloc::string::String;

use fraktor_persistence_kernel_domain::journal::ReplaySession;

use crate::{lifecycle::PersistenceCommand, replay::ReplayResult};

/// Tracks how far the replay of an inclusive range of sequence numbers has come.
///
/// Each batch covers `page_size` sequence numbers. Ignores the results of other recoveries, and
/// asks for the next batch only after the last one was acknowledged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayPager {
  persistence_id: String,
  session_id: u64,
  batch_id: u64,
  page_size: u64,
  /// `None` when the replay has ended.
  session: Option<ReplaySession>,
}

impl ReplayPager {
  /// Constructs a pager for `[from_sequence_nr, to_sequence_nr]` that replays at most
  /// `max_events` events.
  ///
  /// The replay asks for every batch up to `to_sequence_nr`, so this must not be above the highest
  /// sequence number of the journal.
  #[must_use]
  pub const fn new(
    persistence_id: String,
    session_id: u64,
    batch_id: u64,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max_events: u64,
    page_size: u64,
  ) -> Self {
    let session = ReplaySession::new(from_sequence_nr, to_sequence_nr, max_events, to_sequence_nr);
    Self { persistence_id, session_id, batch_id, page_size, session }
  }

  /// Returns `true` when the replay is complete, failed, or had nothing to read.
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.session.is_none()
  }

  /// Returns `true` when the pager is waiting for [`Self::ack_batch`] before issuing another batch.
  #[must_use]
  pub fn is_awaiting_ack(&self) -> bool {
    self.session.is_some_and(|session| session.acknowledge().is_some())
  }

  /// Returns how many more events this replay may read.
  #[must_use]
  pub fn remaining_budget(&self) -> u64 {
    self.session.map_or(0, ReplaySession::remaining)
  }

  /// Returns the request for the next batch, or `None` if closed or awaiting acknowledgement.
  #[must_use]
  pub fn next_read(&self) -> Option<PersistenceCommand> {
    let session = self.session.filter(|session| session.acknowledge().is_none())?;
    Some(PersistenceCommand::ReplayPage {
      session_id: self.session_id,
      batch_id: self.batch_id,
      persistence_id: self.persistence_id.clone(),
      from_sequence_nr: session.next(),
      to_sequence_nr: session.batch_end(self.page_size),
      max: session.remaining(),
    })
  }

  /// Takes the result of the requested batch and returns it.
  ///
  /// Returns `None` if it belongs to another recovery, or if no batch was requested.
  pub fn accept_page(&mut self, session_id: u64, batch_id: u64, result: ReplayResult) -> Option<ReplayResult> {
    if session_id != self.session_id || batch_id != self.batch_id || self.is_awaiting_ack() {
      return None;
    }
    let session = self.session.take()?;
    if let Ok(events) = &result {
      self.session = session.complete_batch(session.batch_end(self.page_size), events.len() as u64);
    }
    Some(result)
  }

  /// Acknowledges the last batch so that the pager may ask for the next one.
  ///
  /// Returns `false` if `(session_id, batch_id)` does not match or no batch awaits it.
  pub fn ack_batch(&mut self, session_id: u64, batch_id: u64) -> bool {
    let acknowledged = self.session.and_then(ReplaySession::acknowledge);
    if acknowledged.is_none() || session_id != self.session_id || batch_id != self.batch_id {
      return false;
    }
    self.session = acknowledged;
    true
  }
}
