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

//! The pages that the in-memory read journal reads.

use std::{fmt::Debug, sync::Arc, time::Duration};

use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch},
  read_journal::{QueryPage, ReadJournalChange, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  PortFuture,
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{
  dilated,
  fault::{DurableStateFault, JournalFault, WakeGate},
  memory::{InMemoryDurableStateStore, InMemoryJournal, InMemoryReadJournal},
};

const START: ReadJournalOffset = ReadJournalOffset::NoOffset;

fn done<T>(call: impl PortFuture<Output = T>) -> T {
  drive_port_future(call, dilated(Duration::from_secs(5))).expect("the memory answers")
}

fn batch(pid: &str, rows: &[(u64, &str)]) -> JournalWriteBatch {
  let row = |&(sequence_nr, tag): &(u64, &str)| JournalRecord {
    persistence_id: pid.into(),
    sequence_nr,
    payload: format!("{pid}-{sequence_nr}").into_bytes(),
    serializer_id: 3,
    manifest: "event".into(),
    adapter_manifest: Arc::default(),
    writer_uuid: "writer".into(),
    timestamp_millis: 40 + sequence_nr,
    tags: vec![tag.into(), "all".into()],
    deleted: tag == "deleted",
  };
  JournalWriteBatch::new(pid.into(), rows.iter().map(row).collect()).expect("batch")
}

fn write(journal: &InMemoryJournal, pid: &str, rows: &[(u64, &str)]) {
  assert_eq!(done(journal.write_messages(vec![batch(pid, rows)])), Ok(vec![Ok(())]));
}

fn at(position: u64) -> ReadJournalOffset {
  ReadJournalOffset::from_position(position)
}

/// The names, numbers and offsets of a page, and its highest offset.
fn by_tag(
  reader: &InMemoryReadJournal,
  tag: &str,
  after: u64,
  to: Option<u64>,
  limit: usize,
) -> (Vec<(String, u64, u64)>, u64) {
  let QueryPage { rows, highest } =
    done(reader.events_by_tag(tag, &at(after), to.map(at).as_ref(), limit)).expect("a page");
  let position = |offset: &ReadJournalOffset| offset.position().expect("a sequence offset");
  let rows = rows.into_iter().map(|row| (row.persistence_id, row.sequence_nr, position(&row.offset)));
  (rows.collect(), position(&highest))
}

fn rows(expected: &[(&str, u64, u64)]) -> Vec<(String, u64, u64)> {
  expected.iter().map(|&(pid, sequence_nr, offset)| (pid.to_owned(), sequence_nr, offset)).collect()
}

#[test]
fn a_tag_page_holds_the_rows_between_its_offsets() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (vec![], 0));
  write(&journal, "b", &[(1, "red"), (2, "blue")]);
  write(&journal, "a", &[(1, "red")]);
  write(&journal, "b", &[(3, "red"), (4, "deleted")]);
  for (after, to, limit, expected) in [
    (0, None, 9, [("b", 1, 1), ("a", 1, 3), ("b", 3, 4)].as_slice()),
    (0, None, 2, &[("b", 1, 1), ("a", 1, 3)]),
    (1, None, 9, &[("a", 1, 3), ("b", 3, 4)]),
    (0, Some(3), 9, &[("b", 1, 1), ("a", 1, 3)]),
    (3, Some(3), 9, &[]),
    (3, Some(1), 9, &[]),
    (4, None, 9, &[]),
    (u64::MAX, None, 9, &[]),
    (0, None, 0, &[]),
  ] {
    // The highest offset is the one of the tag, whatever the range.
    assert_eq!(by_tag(&reader, "red", after, to, limit), (rows(expected), 4), "{after} {to:?} {limit}");
  }
  let page = done(reader.events_by_tag("blue", &START, None, 9)).expect("a page");
  let [row] = page.rows.as_slice() else { panic!("one event: {page:?}") };
  assert_eq!((row.payload.as_slice(), row.serializer_id, row.manifest.as_str()), (&b"b-2"[..], 3, "event"));
  assert_eq!((row.timestamp_millis, row.tags.as_slice()), (42, &["blue".to_owned(), "all".to_owned()][..]));
}

#[test]
fn a_deleted_event_leaves_every_query_and_its_offset_stays_used() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  write(&journal, "a", &[(1, "red"), (2, "red")]);
  assert_eq!(done(journal.delete_messages_to("a", 2)), Ok(()));
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (vec![], 0));
  let page = done(reader.events_by_persistence_id("a", 1, u64::MAX, 9)).expect("a page");
  assert_eq!((page.rows.len(), page.highest), (0, 2), "the sequence number stays");
  let names = done(reader.persistence_ids(None, None, 9)).expect("a page");
  assert_eq!((names.rows, names.highest), (vec!["a".to_owned()], at(1)), "the name stays");
  write(&journal, "a", &[(3, "red")]);
  assert_eq!(by_tag(&reader, "red", 2, None, 9), (rows(&[("a", 3, 3)]), 3));
}

#[test]
fn refused_and_empty_writes_take_no_offset() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  journal.inject_fault(JournalFault::RejectBatch { batch_index: 0, reason: "no".into() });
  let decisions = done(journal.write_messages(vec![batch("a", &[(1, "red")]), batch("b", &[(1, "red")])]));
  assert_eq!(decisions, Ok(vec![Err(JournalError::Rejected("no".into())), Ok(())]));
  let failure = JournalError::IoFailure("disk".into());
  journal.inject_fault(JournalFault::WriteFail(failure.clone()));
  assert_eq!(done(journal.write_messages(vec![batch("a", &[(1, "red")])])), Err(failure));
  write(&journal, "nothing", &[]);
  write(&journal, "a", &[(1, "red")]);
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (rows(&[("b", 1, 1), ("a", 1, 2)]), 2));
  assert_eq!(done(reader.persistence_ids(None, None, 9)).expect("a page").rows, ["a", "b"]);
}

#[test]
fn an_entity_page_holds_each_number_once() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  write(&journal, "a", &[(1, "red"), (2, "red"), (3, "red")]);
  write(&journal, "a", &[(2, "again")]);
  let read = |from, to, limit| {
    let page = done(reader.events_by_persistence_id("a", from, to, limit)).expect("a page");
    assert_eq!(page.highest, 3);
    page.rows.into_iter().map(|row| (row.sequence_nr, row.tags[0].clone())).collect::<Vec<_>>()
  };
  let (first, second, third) = ((1, "red".to_owned()), (2, "again".to_owned()), (3, "red".to_owned()));
  assert_eq!(read(0, u64::MAX, 9), [first.clone(), second.clone(), third.clone()]);
  assert_eq!(read(1, 9, 2), [first, second.clone()]);
  assert_eq!(read(2, 3, 9), [second, third]);
  assert!(read(3, 2, 9).is_empty() && read(4, 9, 9).is_empty() && read(1, 9, 0).is_empty());
  assert_eq!(done(reader.events_by_persistence_id("b", 1, 9, 9)), Ok(QueryPage { rows: vec![], highest: 0 }));
}

#[test]
fn a_page_of_names_leaves_out_the_later_ones() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  for (pid, sequence_nr) in [("c", 1), ("a", 1), ("c", 2), ("b", 1)] {
    write(&journal, pid, &[(sequence_nr, "red")]);
  }
  for (cursor, to, limit, expected) in [
    (None, None, 9, &["a", "b", "c"] as &[&str]),
    (None, None, 2, &["a", "b"]),
    (Some("a"), None, 9, &["b", "c"]),
    (Some("aa"), None, 9, &["b", "c"]),
    (None, Some(2), 9, &["a", "c"]),
    (Some("c"), None, 9, &[]),
  ] {
    let page = done(reader.persistence_ids(cursor, to.map(at).as_ref(), limit)).expect("a page");
    assert_eq!((page.rows, page.highest), (expected.iter().map(|name| (*name).to_owned()).collect(), at(4)));
  }
}

fn state(pid: &str, revision: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision,
    payload: vec![revision as u8],
    serializer_id: 3,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: 40,
  }
}

#[test]
fn a_change_page_holds_the_last_change_of_each_state() {
  let states = InMemoryDurableStateStore::new();
  let reader = InMemoryReadJournal::new(&InMemoryJournal::new()).with_durable_state(&states);
  let changes = |tag: &str, after, to: Option<u64>, limit| {
    let page = done(reader.durable_state_changes(tag, &at(after), to.map(at).as_ref(), limit)).expect("a page");
    let row = |row: &ReadJournalChange| {
      let ReadJournalChange { offset, revision, payload, .. } = row;
      (offset.position().expect("a sequence offset"), *revision, payload.clone())
    };
    (page.rows.iter().map(row).collect::<Vec<_>>(), page.highest.position().expect("a sequence offset"))
  };
  for record in [state("a", 1, "red"), state("b", 1, "red"), state("c", 1, "blue"), state("a", 2, "red")] {
    assert_eq!(done(states.upsert_object(record)), Ok(()));
  }
  // Neither a refused write nor a failed one takes an offset.
  let conflict = DurableStateError::RevisionConflict { expected: 3, actual: 9 };
  assert_eq!(done(states.upsert_object(state("a", 9, "red"))), Err(conflict.clone()));
  assert_eq!(done(states.delete_object("a", Some(9))), Err(conflict));
  states.inject_fault(DurableStateFault::UpsertFail(DurableStateError::IoFailure("disk".into())));
  assert!(done(states.upsert_object(state("a", 3, "red"))).is_err());
  assert_eq!(changes("red", 0, None, 9), (vec![(2, 1, Some(vec![1])), (4, 2, Some(vec![2]))], 4));
  assert_eq!(changes("red", 0, None, 1), (vec![(2, 1, Some(vec![1]))], 4));
  assert_eq!(changes("red", 0, Some(3), 9), (vec![(2, 1, Some(vec![1]))], 4));
  assert_eq!(changes("red", 4, None, 9), (vec![], 4));

  // A deletion keeps the tag, and a state can change its own.
  assert_eq!(done(states.delete_object("b", Some(2))), Ok(()));
  assert_eq!(done(states.get_object("b")), Ok((None, 2)));
  assert_eq!(done(states.upsert_object(state("a", 3, "blue"))), Ok(()));
  assert_eq!(changes("red", 0, None, 9), (vec![(5, 2, None)], 5));
  assert_eq!(changes("blue", 3, None, 9), (vec![(6, 3, Some(vec![3]))], 6));
  let page = done(reader.durable_state_changes("red", &START, None, 9)).expect("a page");
  assert!(page.rows[0].timestamp_millis > 40, "the time of the deletion");

  // A state that was never stored has no tag, so its deletion is no change and takes no offset
  // (`PersistenceTestKitDurableStateStore.scala:92-100`).
  assert_eq!(done(states.delete_object("never", None)), Ok(()));
  assert_eq!(changes("", 0, None, 9), (vec![], 0));
  assert_eq!(done(states.upsert_object(state("never", 2, "red"))), Ok(()));
  assert_eq!(changes("red", 5, None, 9), (vec![(7, 2, Some(vec![2]))], 7));
}

#[test]
fn queries_leave_the_gates_and_faults_to_the_write_side() {
  let journal = InMemoryJournal::new();
  let reader = InMemoryReadJournal::new(&journal);
  let gate = WakeGate::new();
  journal.arm_gate(gate.clone());
  journal.set_pending_polls(3);
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (vec![], 0));
  let held = journal.write_messages(vec![batch("a", &[(1, "red")])]);
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (vec![], 0), "an open write is not visible");
  // The write that ends first comes first in the order.
  write(&journal, "b", &[(1, "red")]);
  gate.release();
  assert_eq!(done(held), Ok(vec![Ok(())]));
  assert_eq!(by_tag(&reader, "red", 0, None, 9), (rows(&[("b", 1, 1), ("a", 1, 2)]), 2));
}

fn refused<T: Debug>(page: Result<T, ReadJournalError>) -> String {
  page.expect_err("a refused query").to_string()
}

#[test]
fn unsupported_queries_name_their_cause() {
  let reader = InMemoryReadJournal::new(&InMemoryJournal::new());
  assert_eq!(
    refused(done(reader.durable_state_changes("red", &START, None, 9))),
    "unsupported read journal query: the in-memory read journal has no durable state store"
  );
  let reader = reader.with_durable_state(&InMemoryDurableStateStore::new());
  let opaque = ReadJournalOffset::Opaque("token".into());
  let expected = "invalid read journal offset: Opaque(..) is not a sequence offset";
  assert_eq!(refused(done(reader.events_by_tag("red", &opaque, None, 9))), expected);
  assert_eq!(refused(done(reader.events_by_tag("red", &START, Some(&opaque), 9))), expected);
  assert_eq!(refused(done(reader.persistence_ids(None, Some(&opaque), 9))), expected);
  assert_eq!(refused(done(reader.durable_state_changes("red", &opaque, None, 9))), expected);
}
