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

//! The part of a store that one page of a query reads.

use std::collections::BTreeMap;

use fraktor_persistence_domain::QueryCursor;
use fraktor_persistence_port::read_journal::{QueryPage, ReadJournalError, ReadJournalOffset};

/// The first `limit` rows after `after` and up to `to`.
#[derive(Clone, Copy)]
pub(crate) struct QueryWindow {
  after: u64,
  to: u64,
  limit: usize,
}

impl QueryWindow {
  pub(crate) fn new(
    after: &ReadJournalOffset,
    to: Option<&ReadJournalOffset>,
    limit: usize,
  ) -> Result<Self, ReadJournalError> {
    Ok(Self { after: after.position()?, to: to.map_or(Ok(u64::MAX), ReadJournalOffset::position)?, limit })
  }

  /// Orders `stored` by its offsets, and takes the rows of this window.
  pub(crate) fn page<S, T>(
    self,
    stored: impl Iterator<Item = (u64, S)>,
    row: impl Fn(S) -> T,
  ) -> QueryPage<T, ReadJournalOffset> {
    let stored: BTreeMap<u64, S> = stored.collect();
    let highest = stored.last_key_value().map_or(0, |(offset, _)| *offset);
    let found = stored
      .into_iter()
      .filter(|(offset, _)| QueryCursor::advances(false, *offset != 0, *offset > self.after, false, *offset > self.to));
    let rows = found.take(self.limit).map(|(_, stored)| row(stored)).collect();
    QueryPage { rows, highest: ReadJournalOffset::from_position(highest) }
  }
}
