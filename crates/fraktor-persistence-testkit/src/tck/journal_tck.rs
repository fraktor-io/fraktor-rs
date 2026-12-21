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

//! Reusable third-party Plugin TCK conformance suite for [`JournalPort`].

use fraktor_persistence_kernel::resolve_journal;
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  PersistencePluginId,
};

use crate::{
  memory::InMemoryPluginRegistry,
  tck::{
    driver::{drive_mode, plugin_id},
    TckMode,
  },
};

enum JournalTarget<J> {
  Direct(J),
  Registry { registry: Box<InMemoryPluginRegistry>, id: PersistencePluginId },
}

impl<J: JournalPort> JournalTarget<J> {
  fn new(mode: TckMode, journal: J) -> Self {
    if !mode.uses_registry() {
      return Self::Direct(journal);
    }
    let id = plugin_id("tck.journal");
    let mut registry = Box::new(InMemoryPluginRegistry::new());
    registry.register_journal(id.clone(), journal);
    registry.set_default_journal(id.clone());
    Self::Registry { registry, id }
  }

  fn write(&mut self, mode: TckMode, batches: Vec<JournalWriteBatch>) -> WriteResult {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.write_messages(batches)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_mut(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.write_messages_erased(batches))
      },
    }
  }

  fn replay(&mut self, mode: TckMode, read: ReplayRead<'_>) -> ReplayResult {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.replay_messages(read)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_mut(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.replay_messages_erased(read))
      },
    }
  }

  fn delete_to(&mut self, mode: TckMode, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.delete_messages_to(pid, to_seq)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_mut(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.delete_messages_to_erased(pid, to_seq))
      },
    }
  }

  fn read_highest(&mut self, mode: TckMode, pid: &str, from_seq: u64) -> Result<u64, JournalError> {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.read_highest_sequence_nr(pid, from_seq)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_mut(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.read_highest_sequence_nr_erased(pid, from_seq))
      },
    }
  }

  fn drop_unpolled_write(&mut self, batches: Vec<JournalWriteBatch>) {
    match self {
      | Self::Direct(j) => drop(j.write_messages(batches)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_mut(), Some(id)).expect("registered journal");
        drop(erased.write_messages_erased(batches));
      },
    }
  }
}

/// Reusable conformance test suite verifying any [`JournalPort`] implementation against
/// Apache Pekko v2.0.0 and `#941` port contracts.
pub struct JournalTck;

impl JournalTck {
  /// Runs the full journal conformance suite across all four [`TckMode`] routes.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`JournalPort`] violates any conformance invariant.
  pub fn run<J: JournalPort>(mut factory: impl FnMut() -> J) {
    for mode in TckMode::all() {
      Self::run_mode(mode, &mut factory);
    }
  }

  /// Runs the full journal conformance suite for a single [`TckMode`] route.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`JournalPort`] violates any conformance invariant.
  pub fn run_mode<J: JournalPort>(mode: TckMode, mut factory: impl FnMut() -> J) {
    Self::check_lazy_and_writes(mode, factory());
    Self::check_overlap_markers_and_delete(mode, factory());
  }

  /// Verifies that a failing replay returns a same-read prefix bounded by `read.max`
  /// that matches `expected_prefix` before its failure cause.
  ///
  /// # Panics
  ///
  /// Panics if the replay succeeds, exceeds `read.max`, or delivers a mismatched prefix.
  pub fn verify_replay_failure_prefix<J: JournalPort>(
    journal: J,
    mode: TckMode,
    read: ReplayRead<'_>,
    expected_prefix: &[JournalRecord],
  ) -> JournalError {
    let mut target = JournalTarget::new(mode, journal);
    let failure = target.replay(mode, read).expect_err("expected ReplayFailure");
    assert!((failure.prefix.len() as u64) <= read.max, "ReplayFailure prefix exceeded read.max");
    assert_eq!(failure.prefix, expected_prefix, "same-read prefix must precede failure");
    failure.cause
  }

  fn check_lazy_and_writes<J: JournalPort>(mode: TckMode, journal: J) {
    let mut target = JournalTarget::new(mode, journal);
    target.drop_unpolled_write(vec![batch("lazy", vec![rec("lazy", 1, "w1", false)])]);
    assert_eq!(target.read_highest(mode, "lazy", 0).expect("read highest"), 0);
    assert_eq!(target.read_highest(mode, "lazy", 50).expect("read highest with hint"), 0);
    assert!(target.replay(mode, read_req("lazy", 1, 10, 0, 5)).expect("empty replay").is_empty());

    let ba = batch("a", vec![rec("a", 1, "w1", false), rec("a", 2, "w1", false), rec("a", 3, "w1", false)]);
    let bb = batch("b", vec![rec("b", 1, "w2", false)]);
    assert_eq!(target.write(mode, vec![ba, bb]).expect("write batches"), vec![Ok(()), Ok(())]);
    assert_eq!(
      (
        target.read_highest(mode, "a", 0).expect("highest a"),
        target.read_highest(mode, "a", 99).expect("highest a hint")
      ),
      (3, 3)
    );
    assert_eq!(target.read_highest(mode, "b", 0).expect("highest b"), 1);
    assert!(target.replay(mode, read_req("a", 1, 3, 0, 0)).expect("zero max replay").is_empty());
    assert!(target.replay(mode, read_req("a", 3, 1, 0, 5)).expect("inverted range replay").is_empty());
    assert!(target.replay(mode, read_req("a", 1, 3, 10, 5)).expect("past end replay").is_empty());
    let seqs: Vec<u64> =
      collect_pages(&mut target, mode, read_req("a", 1, 3, 0, 1), 3).iter().map(|r| r.sequence_nr).collect();
    assert_eq!(seqs, vec![1, 2, 3]);
  }

  fn check_overlap_markers_and_delete<J: JournalPort>(mode: TckMode, journal: J) {
    let mut target = JournalTarget::new(mode, journal);
    let rows = vec![
      rec("ov", 1, "a", false),
      rec("ov", 2, "a", false),
      rec("ov", 2, "b", false),
      rec("ov", 3, "b", true),
      rec("ov", 4, "b", false),
    ];
    let keep = batch("keep", vec![rec("keep", 1, "a", false)]);
    assert_eq!(target.write(mode, vec![batch("ov", rows), keep]).expect("write overlap"), vec![Ok(()), Ok(())]);

    let all = collect_pages(&mut target, mode, read_req("ov", 1, 4, 0, 2), 5);
    let view: Vec<(u64, &str, bool)> = all.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_str(), r.deleted)).collect();
    assert_eq!(view, vec![(1, "a", false), (2, "a", false), (2, "b", false), (3, "b", true), (4, "b", false)]);
    let cap_rows = collect_pages(&mut target, mode, read_req("ov", 1, 2, 0, 1), 3);
    let cap: Vec<(u64, &str)> = cap_rows.iter().map(|r| (r.sequence_nr, r.writer_uuid.as_str())).collect();
    assert_eq!(cap, vec![(1, "a"), (2, "a"), (2, "b")]);

    target.delete_to(mode, "ov", 2).expect("delete to 2");
    assert!(target.read_highest(mode, "ov", 0).expect("highest after delete") >= 4);
    let live: Vec<u64> = collect_pages(&mut target, mode, read_req("ov", 1, 4, 0, 2), 5)
      .into_iter()
      .filter(|r| !r.deleted)
      .map(|r| r.sequence_nr)
      .collect();
    assert_eq!(live, vec![4]);
    target.delete_to(mode, "ov", 4).expect("delete all");
    assert!(target.read_highest(mode, "ov", 0).expect("highest after delete all") >= 4);
    assert_eq!(target.read_highest(mode, "keep", 0).expect("highest keep"), 1);
  }
}

fn collect_pages<J: JournalPort>(
  target: &mut JournalTarget<J>,
  mode: TckMode,
  base: ReplayRead<'_>,
  max_records: usize,
) -> Vec<JournalRecord> {
  let mut out = Vec::new();
  let mut offset = base.raw_offset;
  let max_pages = max_records.saturating_add(1);
  for _ in 0..max_pages {
    let mut req = base;
    req.raw_offset = offset;
    let page = target.replay(mode, req).expect("replay page");
    assert!((page.len() as u64) <= base.max, "replay page exceeded max");
    if page.is_empty() {
      return out;
    }
    let next_len = out.len().saturating_add(page.len());
    assert!(
      next_len <= max_records,
      "replay pagination exceeded expected bound ({max_records}) at raw_offset={offset}; journal may be ignoring raw_offset"
    );
    offset = offset.saturating_add(page.len() as u64);
    out.extend(page);
  }
  panic!(
    "replay pagination did not terminate within {max_pages} pages for persistence_id `{}` (collected {} records)",
    base.persistence_id,
    out.len()
  );
}

fn read_req(pid: &str, from: u64, to: u64, raw_offset: u64, max: u64) -> ReplayRead<'_> {
  ReplayRead {
    persistence_id: pid,
    session_id: 7,
    batch_id: 11,
    from_sequence_nr: from,
    to_sequence_nr: to,
    raw_offset,
    max,
  }
}

fn batch(pid: &str, rows: Vec<JournalRecord>) -> JournalWriteBatch {
  JournalWriteBatch::new(pid.into(), rows).expect("matching batch persistence_id")
}

fn rec(pid: &str, seq: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "tck".into(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 10,
    tags: vec!["tck-tag".into()],
    deleted,
  }
}
