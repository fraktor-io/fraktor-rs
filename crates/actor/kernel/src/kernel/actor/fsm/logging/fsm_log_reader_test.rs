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

//! Unit tests for [`FsmLogReader`](super::FsmLogReader): the order and
//! the bound of the rolling log `LoggingFSM.getLog` reads
//! (`FSM.scala:963-1026`), and the lock rules of CLAUDE.md for a log a
//! handler closure keeps.

use alloc::collections::VecDeque;
use alloc::vec;
use alloc::vec::Vec;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use super::FsmLogReader;
use crate::kernel::actor::fsm::logging::FsmLogEntry;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, Weak};

fn names(reader: &FsmLogReader<i32, i32>) -> Vec<(i32, i32, &'static str)> {
  reader
    .get_log()
    .into_iter()
    .map(|entry| {
      let event = *entry.event().downcast_ref::<&'static str>().expect("a text event");
      (*entry.state_name(), *entry.state_data(), event)
    })
    .collect()
}

#[test]
fn get_log_returns_the_entries_oldest_first_up_to_the_depth() {
  let reader = FsmLogReader::new(3);
  assert!(names(&reader).is_empty());
  reader.record(FsmLogEntry::new(1, 0, Message::new("a")));
  reader.record(FsmLogEntry::new(1, 1, Message::new("b")));
  assert_eq!(names(&reader), vec![(1, 0, "a"), (1, 1, "b")]);
  reader.record(FsmLogEntry::new(2, 2, Message::new("c")));
  reader.record(FsmLogEntry::new(2, 3, Message::new("d")));
  assert_eq!(names(&reader), vec![(1, 1, "b"), (2, 2, "c"), (2, 3, "d")]);
  assert_eq!(reader.log_depth(), 3);
}

#[test]
fn a_log_of_depth_zero_records_nothing() {
  let reader = FsmLogReader::new(0);
  reader.record(FsmLogEntry::new(1, 0, Message::new("a")));
  assert!(names(&reader).is_empty());
}

#[test]
fn a_clone_reads_the_same_log() {
  let reader = FsmLogReader::new(2);
  let clone = reader.clone();
  reader.record(FsmLogEntry::new(1, 0, Message::new("a")));
  assert_eq!(names(&clone), vec![(1, 0, "a")]);
}

#[test]
fn dropping_every_handle_frees_the_log() {
  let reader: FsmLogReader<i32, i32> = FsmLogReader::new(2);
  reader.record(FsmLogEntry::new(1, 0, Message::new("a")));
  let weak = Arc::downgrade(&reader.entries);
  let clone = reader.clone();
  drop(reader);
  assert!(weak.upgrade().is_some(), "a clone still holds the log");
  drop(clone);
  assert!(weak.upgrade().is_none(), "the log is freed with its last handle");
}

type Entries = LockCell<DropOneByOne<VecDeque<Arc<FsmLogEntry<i32, ReadsOnDrop>>>>>;

/// Data whose `Drop` takes the lock of the log it was recorded in.
#[derive(Clone)]
struct ReadsOnDrop {
  log: Arc<OnceLock<Weak<Entries>>>,
  reads: Arc<AtomicUsize>,
}

impl Drop for ReadsOnDrop {
  fn drop(&mut self) {
    if let Some(entries) = self.log.get().and_then(Weak::upgrade) {
      let _len = entries.with(|entries| entries.len());
      self.reads.fetch_add(1, Ordering::SeqCst);
    }
  }
}

#[test]
fn an_evicted_entry_is_dropped_outside_the_lock() {
  let reader: FsmLogReader<i32, ReadsOnDrop> = FsmLogReader::new(1);
  let log = Arc::new(OnceLock::new());
  assert!(log.set(Arc::downgrade(&reader.entries)).is_ok());
  let reads = Arc::new(AtomicUsize::new(0));
  reader.record(FsmLogEntry::new(
    1,
    ReadsOnDrop { log: Arc::clone(&log), reads: Arc::clone(&reads) },
    Message::new("a"),
  ));
  assert_eq!(reads.load(Ordering::SeqCst), 0, "nothing is evicted yet");
  // The second record evicts the first entry, whose data takes the log's
  // lock again from its `Drop`: under the lock this would never return.
  // Only the evicted data is dropped during the call, exactly once.
  reader.record(FsmLogEntry::new(
    1,
    ReadsOnDrop { log: Arc::clone(&log), reads: Arc::clone(&reads) },
    Message::new("b"),
  ));
  assert_eq!(reads.load(Ordering::SeqCst), 1, "the evicted data was dropped once, outside the lock");
}
