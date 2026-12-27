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

//! Optional query capabilities of a read journal.

use alloc::{collections::VecDeque, string::String, vec::Vec};
use core::future::Future;

use fraktor_persistence_domain::{PersistenceIdScan, QueryCursor};
use fraktor_persistence_port::read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset};
use fraktor_stream_kernel::kernel::dsl::Source;

use crate::{
  delivered_ids::DeliveredIds,
  query_cursor_stage::{source, Page},
  resume::Resume,
  EventEnvelope, Offset, PersistenceId, ReadJournalSettings,
};

/// Marker for a plugin implementing any subset of the query capabilities.
pub trait ReadJournal {}

pub(crate) type Rows<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;
pub(crate) type Upper<'a> = Option<&'a ReadJournalOffset>;

pub(crate) trait Pages: ReadJournal + Clone + Send + Sync + 'static {
  fn settings(&self) -> ReadJournalSettings;
  fn by_id(
    &self,
    id: &str,
    from: u64,
    to: u64,
    limit: usize,
  ) -> impl Future<Output = Rows<ReadJournalEnvelope, u64>> + Send;
  fn by_tag(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Upper<'_>,
    limit: usize,
  ) -> impl Future<Output = Rows<ReadJournalEnvelope>> + Send;
  fn ids(&self, cursor: Option<&str>, to: Upper<'_>, limit: usize) -> impl Future<Output = Rows<String>> + Send;
}

fn invalid() -> ReadJournalError {
  ReadJournalError::InvalidOffset("read journal returned a non-advancing or out-of-range row".into())
}

/// Queries whose rows arrive in cursor order resume after the last delivered one. The
/// second half is the upper bound, which belongs to one materialization.
macro_rules! resume_after {
  ($($cursor:ty),*) => {$(
    impl Resume for $cursor {
      type Token = Self;

      fn commit(&mut self, token: Self) {
        *self = token;
      }
    }
  )*};
}

type Bound = Option<ReadJournalOffset>;

resume_after!((u64, u64), (Offset, Bound), (Option<PersistenceId>, Bound));

/// Keeps the bound of the first page of a finite query. A row needs a position to be bounded by.
fn capture<T>(bound: Bound, page: &QueryPage<T, ReadJournalOffset>, live: bool) -> Result<Bound, ReadJournalError> {
  if !QueryCursor::reports_bound(page.rows.len(), page.highest != ReadJournalOffset::NoOffset) {
    return Err(invalid());
  }
  Ok(if QueryCursor::captures_bound(bound.is_some(), live) { Some(page.highest.clone()) } else { bound })
}

fn by_id<P: Pages>(port: P, live: bool, id: PersistenceId, from: u64, to: u64) -> Source<EventEnvelope> {
  if !QueryCursor::in_range(from, to, to) {
    return Source::from_vec(Vec::new());
  }
  source((from, to), live, port.settings(), move |(mut next, to), limit| {
    let (p, id) = (port.clone(), id.clone());
    async move {
      let page = p.by_id(id.as_str(), next, to, limit).await?;
      let to = QueryCursor::upper_bound(to, page.highest, live);
      page
        .rows
        .into_iter()
        .map(|row| {
          let row = EventEnvelope::try_from(row)?;
          let end = QueryCursor::upper_bound(to, page.highest, false);
          if row.persistence_id != id || !QueryCursor::in_range(next, row.sequence_nr, end) {
            return Err(invalid());
          }
          let upper;
          (next, upper) = QueryCursor::after_row(row.sequence_nr, to);
          Ok((row, (next, to), upper))
        })
        .collect()
    }
  })
}

fn by_tag<P: Pages>(port: P, live: bool, tag: String, offset: Offset) -> Source<EventEnvelope> {
  source((offset, None), live, port.settings(), move |(mut previous, bound), limit| {
    let (p, tag) = (port.clone(), tag.clone());
    async move {
      let raw = ReadJournalOffset::from(previous);
      previous = Offset::try_from(raw.clone())?;
      let page = p.by_tag(&tag, &raw, bound.as_ref(), limit).await?;
      let bound = capture(bound, &page, live)?;
      let last = bound.clone().map(Offset::try_from).transpose()?;
      page
        .rows
        .into_iter()
        .map(|row| {
          let row = EventEnvelope::try_from(row)?;
          let opaque = matches!((&previous, &row.offset), (Offset::Opaque(a), Offset::Opaque(b)) if a != b);
          if !QueryCursor::advances(
            previous == Offset::NoOffset,
            row.offset != Offset::NoOffset,
            previous < row.offset,
            opaque,
            last.as_ref().is_some_and(|last| row.offset > *last),
          ) {
            return Err(invalid());
          }
          previous = row.offset.clone();
          let upper = last.as_ref() == Some(&previous);
          Ok((row, (previous.clone(), bound.clone()), upper))
        })
        .collect()
    }
  })
}

/// Lexical pagination, for the finite query only. A live query must also find a name
/// created below the last one.
fn current_ids<P: Pages>(port: P) -> Source<PersistenceId> {
  source((None::<PersistenceId>, None), false, port.settings(), move |(mut cursor, bound), limit| {
    let p = port.clone();
    async move {
      let page = p.ids(cursor.as_ref().map(PersistenceId::as_str), bound.as_ref(), limit).await?;
      let bound = capture(bound, &page, false)?;
      page
        .rows
        .into_iter()
        .map(|name| {
          let id = PersistenceId::new(name).ok_or_else(invalid)?;
          if !QueryCursor::advances(
            cursor.is_none(),
            true,
            cursor.as_ref().is_some_and(|prev| prev < &id),
            false,
            false,
          ) {
            return Err(invalid());
          }
          cursor = Some(id.clone());
          Ok((id, (cursor.clone(), bound.clone()), false))
        })
        .collect()
    }
  })
}

/// Follows names in whatever order they are created.
fn live_ids<P: Pages>(port: P) -> Source<PersistenceId> {
  let settings = port.settings();
  source(DeliveredIds::default(), true, settings, move |delivered, limit| discover(port.clone(), delivered, limit))
}

/// Reads from the last delivered name to the end and then from the first one, a page
/// at a time, until a page holds an undelivered name or the whole catalogue is read.
async fn discover<P: Pages>(port: P, delivered: DeliveredIds, limit: usize) -> Page<PersistenceId, PersistenceId> {
  let DeliveredIds { last: origin, seen } = delivered;
  let mut wrapped = origin.is_none();
  let mut scan = origin.clone();
  loop {
    let names = port.ids(scan.as_ref().map(PersistenceId::as_str), None, limit).await?.rows;
    let rows = names.len();
    let mut fresh = VecDeque::new();
    for name in names {
      let id = PersistenceId::new(name).ok_or_else(invalid)?;
      if !QueryCursor::advances(scan.is_none(), true, scan.as_ref().is_some_and(|prev| prev < &id), false, false) {
        return Err(invalid());
      }
      scan = Some(id.clone());
      if PersistenceIdScan::keeps(rows, limit, seen.contains(&id)) {
        fresh.push_back((id.clone(), id, false));
      }
    }
    let passed = origin.is_some() && scan >= origin;
    match PersistenceIdScan::after_page(rows, fresh.len(), wrapped, passed) {
      | PersistenceIdScan::Emit | PersistenceIdScan::Drained => return Ok(fresh),
      | PersistenceIdScan::Next => {},
      | PersistenceIdScan::Restart => (scan, wrapped) = (None, true),
    }
  }
}

// The finite and live capabilities are independent, with identical input and output types.
macro_rules! query {
  ($capability:ident, $method:ident, $read:ident $(($live:literal))?, $out:ty, $doc:literal $(, $arg:ident: $ty:ty)*) => {
    #[doc = $doc]
    pub trait $capability: ReadJournal {
      #[doc = $doc]
      fn $method(&self, $($arg: $ty),*) -> Source<$out>;
    }
    impl<P: Pages> $capability for P {
      fn $method(&self, $($arg: $ty),*) -> Source<$out> {
        $read(self.clone(), $($live,)? $($arg),*)
      }
    }
  };
}

query!(EventsByPersistenceIdQuery, events_by_persistence_id, by_id(true), EventEnvelope,
  "Follow an inclusive sequence range until its upper bound.", id: PersistenceId, from: u64, to: u64);
query!(CurrentEventsByPersistenceIdQuery, current_events_by_persistence_id, by_id(false), EventEnvelope,
  "Read the inclusive sequence range up to the highest number stored when the first page is read.", id: PersistenceId, from: u64, to: u64);
query!(EventsByTagQuery, events_by_tag, by_tag(true), EventEnvelope,
  "Follow tagged events after the supplied offset.", tag: String, offset: Offset);
query!(CurrentEventsByTagQuery, current_events_by_tag, by_tag(false), EventEnvelope,
  "Read tagged events after the supplied offset that are stored when the first page is read.", tag: String, offset: Offset);
query!(
  PersistenceIdsQuery,
  persistence_ids,
  live_ids,
  PersistenceId,
  "Follow distinct persistence identifiers in any creation order. Each subscription keeps the names it has delivered."
);
query!(
  CurrentPersistenceIdsQuery,
  current_persistence_ids,
  current_ids,
  PersistenceId,
  "Read the persistence identifiers that exist when the first page is read."
);
