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

//! Per-guardian `watched_by` table owned directly by a built-in guardian handle.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::SharedTables;
use crate::kernel::sync::LockCell;

/// Per-guardian table of watchers watching one built-in guardian (`/`, `/user`,
/// or `/system`), replacing the system-wide `non_cell_watched_by` table.
pub(crate) struct GuardianWatches {
  watched_by: LockCell<Vec<(ActorRef, ActorRef)>>,
}

impl GuardianWatches {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self { watched_by: LockCell::new(locks.new_lock(), "GuardianWatches::watched_by", Vec::new()) }
  }

  /// Records `(watchee, watcher)` unless already present.
  pub(in super::super) fn add_watcher(&self, watchee: ActorRef, watcher: ActorRef) {
    if watchee == watcher {
      return;
    }
    self.watched_by.with(|list| {
      if !list
        .iter()
        .any(|(held, held_watcher)| SharedTables::same_watch_target(held, &watchee) && held_watcher == &watcher)
      {
        list.push((watchee, watcher));
      }
    });
  }

  /// Removes `(watchee, watcher)` and drops removed handles outside the lock.
  pub(in super::super) fn remove_watcher(&self, watchee: &ActorRef, watcher: &ActorRef) {
    let removed = self.watched_by.with(|list| {
      let mut kept = Vec::with_capacity(list.len());
      let mut dropped = Vec::new();
      for pair in mem::take(list) {
        if SharedTables::same_watch_target(&pair.0, watchee) && &pair.1 == watcher {
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      *list = kept;
      dropped
    });
    drop(removed);
  }

  /// Removes and returns all watchers of this guardian.
  pub(in super::super) fn take_watchers(&self) -> Vec<(ActorRef, ActorRef)> {
    self.watched_by.with(mem::take)
  }

  /// Clears all watcher entries, dropping them outside the lock.
  pub(in super::super) fn clear(&self) {
    let dropped = self.watched_by.with(mem::take);
    drop(dropped);
  }
}
