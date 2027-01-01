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

//! The rolling event log of a logging finite state machine.

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::kernel::actor::fsm::logging::FsmLogEntry;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "fsm_log_reader_test.rs"]
mod tests;

/// The entries of a rolling log, oldest first, shared by its handles.
type SharedEntries<S, D> = Arc<LockCell<DropOneByOne<VecDeque<Arc<FsmLogEntry<S, D>>>>>>;

/// A handle to the rolling event log of a logging
/// [`Fsm`](crate::kernel::actor::fsm::Fsm).
///
/// Mirrors `LoggingFSM.getLog`. A Pekko subclass calls `getLog` on
/// itself from a state function; the port's state functions are
/// closures, so [`Fsm::with_log_depth`](crate::kernel::actor::fsm::Fsm::with_log_depth)
/// hands out this handle, which a closure keeps and reads. The machine
/// records each event it processes into the same log before the state
/// function sees it. The log belongs to one machine instance: a
/// restarted actor builds a new machine with a new log, so the entries
/// are lost on restart, as the original documents.
pub struct FsmLogReader<S, D> {
  depth: usize,
  entries: SharedEntries<S, D>,
}

impl<S, D> Clone for FsmLogReader<S, D> {
  fn clone(&self) -> Self {
    Self { depth: self.depth, entries: Arc::clone(&self.entries) }
  }
}

impl<S, D> FsmLogReader<S, D> {
  /// Creates an empty log that keeps the latest `depth` entries.
  pub(crate) fn new(depth: usize) -> Self {
    let entries = DropOneByOne(VecDeque::with_capacity(depth));
    Self { depth, entries: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "FsmLogReader::entries", entries)) }
  }

  /// Returns how many entries the log keeps.
  ///
  /// Mirrors `LoggingFSM.logDepth`.
  pub fn log_depth(&self) -> usize {
    self.depth
  }

  /// Records `entry` as the newest, dropping the oldest when the log is
  /// full. A log of depth zero records nothing, as the original's arrays
  /// of length zero hold nothing.
  pub(crate) fn record(&self, entry: FsmLogEntry<S, D>) {
    if self.depth == 0 {
      return;
    }
    let entry = Arc::new(entry);
    let depth = self.depth;
    // The entry that falls out is dropped after the lock is released,
    // so a value whose `Drop` reads this log does not re-enter it.
    let evicted = self.entries.with(|entries| {
      let evicted = if entries.len() == depth { entries.pop_front() } else { None };
      entries.push_back(entry);
      evicted
    });
    drop(evicted);
  }
}

impl<S: Clone, D: Clone> FsmLogReader<S, D> {
  /// Returns the recorded entries, oldest first.
  ///
  /// Mirrors `LoggingFSM.getLog`: the log is filled with each incoming
  /// event before the state function handles it, so the entry of the
  /// event being handled is the last one.
  pub fn get_log(&self) -> Vec<FsmLogEntry<S, D>> {
    // Only the shared entries are taken under the lock; the state and
    // data are copied after it is released. A copy may panic, and the
    // others then go while that panic unwinds.
    let entries: DropOneByOne<Vec<Arc<FsmLogEntry<S, D>>>> =
      DropOneByOne(self.entries.with(|entries| entries.iter().cloned().collect()));
    let mut copies = DropOneByOne(Vec::with_capacity(entries.len()));
    for entry in entries.iter() {
      copies.push(FsmLogEntry::clone(entry));
    }
    copies.into_inner()
  }
}
