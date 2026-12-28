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

use std::{env, fs, path::PathBuf, process, sync::Arc};

use fraktor_persistence_port::{
  journal::{JournalRecord, JournalWriteBatch},
  read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset},
};
use fraktor_persistence_testkit::tck::file_dispatcher;

use crate::storage::{file_journal::FileJournal, tag_index::Window};

struct TempDir(PathBuf);

impl TempDir {
  fn new(name: &str) -> Self {
    let path = env::temp_dir().join(format!("fraktor-event-queries-{name}-{}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn open(&self) -> FileJournal {
    FileJournal::open(&self.0, file_dispatcher()).expect("open journal")
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

fn write(journal: &FileJournal, pid: &str, sequence_nr: u64) {
  write_from(journal, pid, sequence_nr, "w1");
}

fn write_from(journal: &FileJournal, pid: &str, sequence_nr: u64, writer: &str) {
  let record = JournalRecord {
    persistence_id: pid.into(),
    sequence_nr,
    payload: writer.as_bytes().to_vec(),
    serializer_id: 1,
    manifest: Arc::default(),
    adapter_manifest: Arc::default(),
    writer_uuid: writer.into(),
    timestamp_millis: 0,
    tags: vec!["red".into()],
    deleted: false,
  };
  let batch = JournalWriteBatch::new(pid.into(), vec![record]).expect("batch");
  assert_eq!(journal.core.exec_write(vec![batch]), Ok(vec![Ok(())]));
}

const ALL: Window = Window { after: 0, to: u64::MAX, limit: 10 };

/// Offset, name and number of each row, with the reported highest offset.
fn red(journal: &FileJournal, window: Window) -> (Vec<(u64, String, u64)>, ReadJournalOffset) {
  let QueryPage { rows, highest } = journal.core.query_by_tag("red", window).expect("page");
  (rows.into_iter().map(row).collect(), highest)
}

fn row(event: ReadJournalEnvelope) -> (u64, String, u64) {
  let ReadJournalOffset::Sequence(offset) = event.offset else { panic!("unexpected {:?}", event.offset) };
  (offset, event.persistence_id, event.sequence_nr)
}

#[test]
fn no_query_passes_a_write_that_has_not_ended() {
  let dir = TempDir::new("in-flight");
  let journal = dir.open();
  write(&journal, "a", 1);
  let slow = journal.core.reserve_offsets(1).expect("offset 2");
  write(&journal, "b", 1);
  assert_eq!(red(&journal, ALL), (vec![(1, "a".into(), 1)], ReadJournalOffset::Sequence(1)));
  assert_eq!(journal.core.query_names(None, u64::MAX, 10).rows, ["a"]);
  drop(slow);
  let expected = vec![(1, "a".into(), 1), (3, "b".into(), 1)];
  assert_eq!(red(&journal, ALL), (expected, ReadJournalOffset::Sequence(3)));
  assert_eq!(journal.core.query_names(None, u64::MAX, 10).rows, ["a", "b"]);
}

#[test]
fn deleted_events_leave_the_queries_and_their_offsets_are_not_used_again() {
  let dir = TempDir::new("deleted");
  {
    let journal = dir.open();
    for (pid, sequence_nr) in [("a", 1), ("b", 1), ("a", 2), ("b", 2)] {
      write(&journal, pid, sequence_nr);
    }
    journal.core.exec_delete("a", 1).expect("delete");
    journal.core.exec_delete("b", 2).expect("delete");
    assert_eq!(red(&journal, ALL), (vec![(3, "a".into(), 2)], ReadJournalOffset::Sequence(3)));
  }
  let journal = dir.open();
  assert_eq!(red(&journal, ALL), (vec![(3, "a".into(), 2)], ReadJournalOffset::Sequence(3)));
  let page = journal.core.query_by_id("b", 1, u64::MAX, 10).expect("page");
  assert_eq!((page.rows, page.highest), (vec![], 2));
  assert_eq!(journal.core.query_names(None, u64::MAX, 10).rows, ["a", "b"]);
  write(&journal, "b", 3);
  assert_eq!(red(&journal, Window { after: 3, ..ALL }).0, [(5, "b".into(), 3)]);
}

#[test]
fn a_page_ends_at_its_limit_and_at_the_upper_offset() {
  let dir = TempDir::new("window");
  let journal = dir.open();
  for (pid, sequence_nr) in [("a", 1), ("b", 1), ("a", 2)] {
    write(&journal, pid, sequence_nr);
  }
  let offsets = |window| red(&journal, window).0.into_iter().map(|(offset, ..)| offset).collect::<Vec<_>>();
  assert_eq!(offsets(Window { after: 0, to: 3, limit: 2 }), [1, 2]);
  assert_eq!(offsets(Window { after: 1, to: 2, limit: 2 }), [2]);
  assert_eq!(offsets(Window { after: 3, to: 3, limit: 2 }), [0; 0]);
  assert_eq!(offsets(Window { after: 9, to: 3, limit: 2 }), [0; 0]);
  assert_eq!(offsets(Window { after: 0, to: 3, limit: 0 }), [0; 0]);
  let blue = journal.core.query_by_tag("blue", ALL).expect("page");
  assert_eq!((blue.rows, blue.highest), (vec![], ReadJournalOffset::NoOffset));
  let names = journal.core.query_names(Some("a"), 2, 10);
  assert_eq!((names.rows, names.highest), (vec!["b".to_owned()], ReadJournalOffset::Sequence(2)));
  assert_eq!(journal.core.query_names(None, 1, 10).rows, ["a"]);
}

#[test]
fn the_later_of_two_events_with_one_number_counts() {
  let dir = TempDir::new("overlapping-writers");
  let journal = dir.open();
  write_from(&journal, "a", 1, "old");
  write_from(&journal, "a", 1, "new");
  let page = journal.core.query_by_id("a", 0, u64::MAX, 1).expect("page");
  assert_eq!(page.rows.iter().map(|event| event.payload.as_slice()).collect::<Vec<_>>(), [b"new"]);
}

#[test]
fn an_offset_of_another_kind_is_invalid() {
  let opaque = ReadJournalOffset::Opaque("token".into());
  for window in [Window::new(&opaque, None, 1), Window::new(&ReadJournalOffset::NoOffset, Some(&opaque), 1)] {
    assert!(matches!(window, Err(ReadJournalError::InvalidOffset(_))));
  }
}
