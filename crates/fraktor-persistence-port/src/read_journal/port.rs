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

//! Sans-IO non-blocking read-journal cursor and offset query SPI.

use alloc::{string::String, vec::Vec};

use crate::{
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset},
  PortCompletion,
};

/// Non-blocking read-journal plugin contract supplying cursor/offset batches for read-side queries.
pub trait ReadJournalPort: Send + Sync + 'static {
  /// Queries up to `limit` events for `persistence_id` within `from_sequence_nr..=to_sequence_nr`.
  fn events_by_persistence_id(
    &self,
    persistence_id: &str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
    completion: PortCompletion<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>,
  );

  /// Queries up to `limit` events matching `tag` strictly after `offset`.
  fn events_by_tag(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    limit: usize,
    completion: PortCompletion<Result<Vec<ReadJournalEnvelope>, ReadJournalError>>,
  );

  /// Queries up to `limit` persistence identifiers strictly after `cursor`, if provided.
  fn persistence_ids(
    &self,
    cursor: Option<&str>,
    limit: usize,
    completion: PortCompletion<Result<Vec<String>, ReadJournalError>>,
  );

  /// Queries up to `limit` durable state upserts and deletions for `tag` strictly after `offset`.
  fn durable_state_changes(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    limit: usize,
    completion: PortCompletion<Result<Vec<ReadJournalChange>, ReadJournalError>>,
  );
}
