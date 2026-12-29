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

//! Read-side queries over the logs of a file journal.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::Arc,
};

use fraktor_persistence_port::{
  journal::JournalError,
  read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset},
};

use crate::storage::{
  atomic_io::sync_dir,
  file_journal::{decode_all_frames, FileJournalCore, JournalFrame, StoredEvent},
  tag_index::Window,
};

impl FileJournalCore {
  /// Reads the events that writes have acknowledged. The highest number is taken first, so that no event
  /// of the log that is above it gets into the page.
  pub(crate) fn query_by_id(
    &self,
    pid: &str,
    from: u64,
    to: u64,
    limit: usize,
  ) -> Result<QueryPage<ReadJournalEnvelope, u64>, ReadJournalError> {
    let highest = self.exec_read_highest(pid);
    let to = to.min(highest);
    let mut rows = BTreeMap::new();
    if limit > 0 && from <= to {
      for event in self.live_events(pid)? {
        if (from..=to).contains(&event.record.sequence_nr) {
          // Of two events with one number the later one counts, as a second write replaces the first
          // under its key in `LeveldbStore.scala:153-159`.
          rows.insert(event.record.sequence_nr, event);
          if rows.len() > limit {
            rows.pop_last();
          }
        }
      }
    }
    Ok(QueryPage { rows: rows.into_values().map(envelope).collect(), highest })
  }

  /// Reads the events of `tag` in the order of their offsets.
  pub(crate) fn query_by_tag(
    &self,
    tag: &str,
    mut window: Window,
  ) -> Result<QueryPage<ReadJournalEnvelope, ReadJournalOffset>, ReadJournalError> {
    let select = |window: &mut Window, highest: Option<u64>| {
      let meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
      let highest = highest.unwrap_or_else(|| meta.events.highest(tag));
      window.to = window.to.min(highest);
      (meta.events.select(tag, *window), highest)
    };
    let (mut found, highest) = select(&mut window, None);
    // A deletion may remove every event that the index has named. Only the end of the index ends a query.
    while let Some((last, _)) = found.last() {
      window.after = *last;
      let rows = self.read_events(&found)?;
      if !rows.is_empty() {
        return Ok(QueryPage { rows, highest: ReadJournalOffset::from_position(highest) });
      }
      (found, _) = select(&mut window, Some(highest));
    }
    Ok(QueryPage { rows: Vec::new(), highest: ReadJournalOffset::from_position(highest) })
  }

  pub(crate) fn query_names(
    &self,
    cursor: Option<&str>,
    to: u64,
    limit: usize,
  ) -> QueryPage<String, ReadJournalOffset> {
    let meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
    let (rows, highest) = meta.events.names(cursor, to, limit);
    QueryPage { rows, highest: ReadJournalOffset::from_position(highest) }
  }

  /// Reads each log once, without a lock.
  fn read_events(&self, found: &[(u64, Arc<str>)]) -> Result<Vec<ReadJournalEnvelope>, ReadJournalError> {
    let mut logs: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
    for (offset, pid) in found {
      logs.entry(pid).or_default().insert(*offset);
    }
    let mut rows = BTreeMap::new();
    for (pid, offsets) in logs {
      let events = self.live_events(pid)?;
      rows.extend(events.filter(|event| offsets.contains(&event.offset)).map(|event| (event.offset, envelope(event))));
    }
    Ok(rows.into_values().collect())
  }

  /// The events in the durable part of the log of `pid` that are not deleted.
  fn live_events<'a>(&self, pid: &'a str) -> Result<impl Iterator<Item = StoredEvent> + 'a, ReadJournalError> {
    self.sync_pending_dir(pid, sync_dir).map_err(query_err)?;
    let data = self.read_committed_log(pid).map_err(query_err)?.unwrap_or_default();
    let frames = decode_all_frames(&data).map_err(query_err)?;
    let events = frames.into_iter().filter_map(|frame| match frame {
      | JournalFrame::Batch(events) => Some(events),
      | JournalFrame::HighWater { .. } => None,
    });
    Ok(events.flatten().filter(move |event| !event.record.deleted && event.record.persistence_id.as_ref() == pid))
  }
}

fn envelope(StoredEvent { offset, record }: StoredEvent) -> ReadJournalEnvelope {
  ReadJournalEnvelope {
    offset: ReadJournalOffset::from_position(offset),
    persistence_id: record.persistence_id.to_string(),
    sequence_nr: record.sequence_nr,
    payload: record.payload,
    serializer_id: record.serializer_id,
    manifest: record.manifest.to_string(),
    timestamp_millis: record.timestamp_millis,
    tags: record.tags,
  }
}

fn query_err(err: JournalError) -> ReadJournalError {
  ReadJournalError::IoFailure(err.to_string().into_boxed_str())
}
