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

//! Bounded read-journal queries.

use alloc::string::String;

use crate::{
  read_journal::{QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset},
  PortFuture,
};

/// A read-only plugin. Queries may overlap and borrow their inputs until completion.
/// Each future starts on its first poll and resolves to one finite page or an error.
pub trait ReadJournalPort: Send + Sync + 'static {
  /// Result of [`Self::events_by_persistence_id`].
  type EventsByIdFuture<'a>: PortFuture<Output = Result<QueryPage<ReadJournalEnvelope, u64>, ReadJournalError>> + 'a
  where
    Self: 'a;
  /// Result of [`Self::events_by_tag`].
  type EventsByTagFuture<'a>: PortFuture<Output = Result<QueryPage<ReadJournalEnvelope, ReadJournalOffset>, ReadJournalError>>
    + 'a
  where
    Self: 'a;
  /// Result of [`Self::persistence_ids`].
  type IdsFuture<'a>: PortFuture<Output = Result<QueryPage<String, ReadJournalOffset>, ReadJournalError>> + 'a
  where
    Self: 'a;
  /// Result of [`Self::durable_state_changes`].
  type ChangesFuture<'a>: PortFuture<Output = Result<QueryPage<ReadJournalChange, ReadJournalOffset>, ReadJournalError>>
    + 'a
  where
    Self: 'a;

  /// Queries up to `limit` events for `persistence_id` within `from_sequence_nr..=to_sequence_nr`.
  fn events_by_persistence_id<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
  ) -> Self::EventsByIdFuture<'a>;

  /// Queries up to `limit` events matching `tag` strictly after `offset` and up to `to_offset`, inclusive.
  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a>;

  /// Queries up to `limit` persistence identifiers strictly after `cursor`, if provided.
  ///
  /// `cursor` follows the order of the names. `to_offset` follows the order of their creation and
  /// leaves out every name first stored after that position, wherever it sorts.
  fn persistence_ids<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::IdsFuture<'a>;

  /// Queries up to `limit` durable state upserts and deletions for `tag` strictly after `offset` and up to
  /// `to_offset`, inclusive.
  ///
  /// A page holds the most recent change of each entity only, in offset order. A deletion keeps the tag
  /// of the state it deleted. An entity that has changed after `to_offset` has no row.
  fn durable_state_changes<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::ChangesFuture<'a>;
}
