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

use std::sync::{Arc, Mutex, PoisonError};

use fraktor_persistence_kernel::resolve_journal;
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  PersistencePluginId,
};

use crate::{
  memory::InMemoryPluginRegistry,
  tck::{
    driver::{drive_mode, plugin_id},
    TckMode,
  },
};

/// The lowest and the highest sequence number of a replay, and its limit.
type Window = (u64, u64, u64);

const ALL: Window = (1, u64::MAX, u64::MAX);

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

  fn write(&self, mode: TckMode, batches: Vec<JournalWriteBatch>) -> WriteResult {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.write_messages(batches)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_ref(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.write_messages_erased(batches))
      },
    }
  }

  fn replay_with(
    &self,
    mode: TckMode,
    pid: &str,
    (from, to, max): Window,
    callback: RecoveryCallback,
  ) -> Result<(), JournalError> {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.replay_messages(pid, from, to, max, callback)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_ref(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.replay_messages_erased(pid, from, to, max, callback))
      },
    }
  }

  /// Replays with a callback that wants `wanted` events and refuses the next one. Returns the
  /// events that the journal handed over, the refused one included, and how the replay ended.
  fn replay_some(
    &self,
    mode: TckMode,
    pid: &str,
    window: Window,
    wanted: usize,
  ) -> (Vec<JournalRecord>, Result<(), JournalError>) {
    let shown = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::clone(&shown);
    let callback = Box::new(move |event| {
      let mut events = events.lock().unwrap_or_else(PoisonError::into_inner);
      events.push(event);
      if events.len() > wanted {
        Err(refusal())
      } else {
        Ok(())
      }
    });
    let ended = self.replay_with(mode, pid, window, callback);
    let events = shown.lock().unwrap_or_else(PoisonError::into_inner).clone();
    (events, ended)
  }

  fn expect_events(&self, mode: TckMode, pid: &str, window: Window, expected: &[JournalRecord]) {
    let replayed = self.replay_some(mode, pid, window, usize::MAX);
    assert_eq!(replayed, (expected.to_vec(), Ok(())), "replay of `{pid}` in {window:?}");
  }

  fn delete_to(&self, mode: TckMode, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.delete_messages_to(pid, to_seq)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_ref(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.delete_messages_to_erased(pid, to_seq))
      },
    }
  }

  fn read_highest(&self, mode: TckMode, pid: &str, from_seq: u64) -> Result<u64, JournalError> {
    match self {
      | Self::Direct(j) => drive_mode(mode, j.read_highest_sequence_nr(pid, from_seq)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_ref(), Some(id)).expect("registered journal");
        drive_mode(mode, erased.read_highest_sequence_nr_erased(pid, from_seq))
      },
    }
  }

  fn drop_unpolled_write(&self, batches: Vec<JournalWriteBatch>) {
    match self {
      | Self::Direct(j) => drop(j.write_messages(batches)),
      | Self::Registry { registry, id } => {
        let erased = resolve_journal(registry.as_ref(), Some(id)).expect("registered journal");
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
    Self::check_replay_windows(mode, factory());
    Self::check_overlap_and_delete(mode, factory());
    Self::check_refused_event(mode, factory());
  }

  /// Verifies that a replay of all events of `persistence_id` hands over `expected_prefix` and then
  /// fails. Returns the failure.
  ///
  /// # Panics
  ///
  /// Panics if the replay succeeds or hands over other events.
  pub fn verify_replay_failure<J: JournalPort>(
    journal: J,
    mode: TckMode,
    persistence_id: &str,
    expected_prefix: &[JournalRecord],
  ) -> JournalError {
    let target = JournalTarget::new(mode, journal);
    let (events, ended) = target.replay_some(mode, persistence_id, ALL, usize::MAX);
    assert_eq!(events, expected_prefix, "events before the failure");
    ended.expect_err("the replay must fail")
  }

  fn check_lazy_and_writes<J: JournalPort>(mode: TckMode, journal: J) {
    let target = JournalTarget::new(mode, journal);
    target.drop_unpolled_write(vec![batch("lazy", vec![rec("lazy", 1, "w1", false)])]);
    assert_eq!(target.read_highest(mode, "lazy", 0).expect("read highest"), 0);
    assert_eq!(target.read_highest(mode, "lazy", 50).expect("read highest with hint"), 0);
    target.expect_events(mode, "lazy", (0, u64::MAX, u64::MAX), &[]);

    let rows_a = vec![rec("a", 1, "w1", false), rec("a", 2, "w1", false), rec("a", 3, "w1", false)];
    let rows_b = vec![rec("b", 1, "w2", false)];
    let ba = batch("a", rows_a.clone());
    let bb = batch("b", rows_b.clone());
    assert_eq!(target.write(mode, vec![ba, bb]).expect("write batches"), vec![Ok(()), Ok(())]);
    assert_eq!(
      (
        target.read_highest(mode, "a", 0).expect("highest a"),
        target.read_highest(mode, "a", 99).expect("highest a hint")
      ),
      (3, 3)
    );
    assert_eq!(target.read_highest(mode, "b", 0).expect("highest b"), 1);
    target.expect_events(mode, "a", ALL, &rows_a);
    target.expect_events(mode, "b", ALL, &rows_b);
  }

  /// The windows of `JournalSpec.scala:135-220, 264-291, 405-415`. The highest sequence number of
  /// its answers is read separately here.
  fn check_replay_windows<J: JournalPort>(mode: TckMode, journal: J) {
    const NONE: u64 = u64::MAX;
    let target = JournalTarget::new(mode, journal);
    let rows: Vec<JournalRecord> = (1..=5).map(|number| rec("a", number, "w", false)).collect();
    let mut batches: Vec<JournalWriteBatch> = rows[..3].iter().map(|row| batch("a", vec![row.clone()])).collect();
    batches.push(batch("a", rows[3..].to_vec()));
    assert_eq!(target.write(mode, batches).expect("write"), vec![Ok(()); 4]);

    let check = |window: Window, expected: &[JournalRecord]| {
      target.expect_events(mode, "a", window, expected);
      assert_eq!(target.read_highest(mode, "a", 0), Ok(5));
    };
    check((1, NONE, NONE), &rows);
    check((3, NONE, NONE), &rows[2..]);
    check((1, 3, NONE), &rows[..3]);
    check((1, NONE, 3), &rows[..3]);
    check((2, 3, NONE), &rows[1..3]);
    check((2, 5, 2), &rows[1..3]);
    check((2, 2, NONE), &rows[1..2]);
    check((2, 4, 1), &rows[1..2]);
    check((2, 4, 0), &[]);
    check((3, 2, NONE), &[]);
    target.expect_events(mode, "other", (0, NONE, NONE), &[]);
    assert_eq!(target.read_highest(mode, "other", 0), Ok(0));

    target.delete_to(mode, "a", 3).expect("delete to 3");
    check((0, NONE, NONE), &rows[3..]);
    check((3, NONE, NONE), &rows[3..]);
    check((4, NONE, NONE), &rows[3..]);
    check((1, 2, NONE), &[]);
    check((1, 3, NONE), &[]);
    check((1, 4, NONE), &rows[3..4]);
    // A deleted event does not count towards the limit.
    check((1, NONE, 1), &rows[3..4]);
    // Deleting between paged reads does not skip or duplicate surviving events.
    target.expect_events(mode, "a", (1, 4, 2), &rows[3..4]);
    target.delete_to(mode, "a", 4).expect("delete to 4 mid-replay");
    target.expect_events(mode, "a", (5, 5, 2), &rows[4..5]);
    assert_eq!(target.read_highest(mode, "a", 0), Ok(5));
    target.delete_to(mode, "a", NONE).expect("delete all");
    check((0, NONE, NONE), &[]);
  }

  fn check_overlap_and_delete<J: JournalPort>(mode: TckMode, journal: J) {
    let target = JournalTarget::new(mode, journal);
    let rows = vec![rec("ov", 1, "a", false), rec("ov", 2, "a", false), rec("ov", 2, "b", false)];
    let keep_rows = vec![rec("keep", 1, "a", false)];
    let keep = batch("keep", keep_rows.clone());
    assert_eq!(target.write(mode, vec![batch("ov", rows.clone()), keep]).expect("write overlap"), vec![Ok(()), Ok(())]);
    target.expect_events(mode, "ov", ALL, &rows);
    target.expect_events(mode, "ov", (2, 2, u64::MAX), &rows[1..]);

    target.delete_to(mode, "ov", 1).expect("delete to 1");
    target.expect_events(mode, "ov", ALL, &rows[1..]);
    target.delete_to(mode, "ov", 2).expect("delete all");
    target.expect_events(mode, "ov", ALL, &[]);
    assert_eq!(target.read_highest(mode, "ov", 0), Ok(2));
    assert_eq!(target.read_highest(mode, "keep", 0), Ok(1));
    target.expect_events(mode, "keep", ALL, &keep_rows);
  }

  /// A caller that refuses an event gets no further one, and its error ends the replay.
  fn check_refused_event<J: JournalPort>(mode: TckMode, journal: J) {
    let target = JournalTarget::new(mode, journal);
    let rows: Vec<JournalRecord> = (1..=3).map(|number| rec("a", number, "w", false)).collect();
    assert_eq!(target.write(mode, vec![batch("a", rows.clone())]).expect("write"), vec![Ok(())]);
    assert_eq!(
      target.replay_some(mode, "a", ALL, 1),
      (rows[..2].to_vec(), Err(refusal())),
      "a refused event ends the replay"
    );
    target.expect_events(mode, "a", ALL, &rows);
  }
}

fn refusal() -> JournalError {
  JournalError::Serialization("the caller refuses this event".into())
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
    adapter_manifest: format!("tck-adapter-{seq}"),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 10,
    tags: vec!["tck-tag".into()],
    deleted,
  }
}
