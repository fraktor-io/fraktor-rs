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

//! Per-`FunctionRef` watch and liveness state attached directly to its endpoint.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;

use super::watch_outcome::FunctionWatchOutcome;
use super::watch_state::{FunctionStopWatches, FunctionWatchState};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::cell::RemoteReferences;
use crate::kernel::executor::SharedTables;
use crate::kernel::sync::LockCell;

#[cfg(test)]
#[path = "state_test.rs"]
mod tests;

/// Watch tables and liveness flag owned directly by one `FunctionRef`.
///
/// Replaces the system-wide `function_refs`, `function_parents`,
/// `function_watching`, and `non_cell_watched_by` tables for function
/// references. Every lock section is a pure leaf lock and drops removed
/// handles outside the lock.
pub(crate) struct FunctionRefState {
  watch: LockCell<FunctionWatchState>,
  /// Counts all tables of `watch`, inside its lock.
  remote: RemoteReferences,
}

impl FunctionRefState {
  /// Creates live watch state for a newly created `FunctionRef`.
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self {
      watch: LockCell::new(locks.new_lock(), "FunctionRefState::watch", FunctionWatchState::new()),
      remote: RemoteReferences::new(),
    }
  }

  /// Returns how many remote references this one watches or is watched by.
  pub(in super::super) const fn remote_references(&self) -> &RemoteReferences {
    &self.remote
  }

  /// Returns whether this function reference has not yet been taken by stop.
  pub(crate) fn is_live(&self) -> bool {
    self.watch.with(|state| state.live)
  }

  /// Registers `target` under `FunctionRef::watch` (`ActorRef.scala:1032-1047`).
  ///
  /// Skips recording once stopped (`!state.live`, because `take_on_stop` will
  /// never run again to drain it). A `target` that is `watcher` itself is
  /// recorded as a flag (preventing a strong `RoutedBoundary ->
  /// FunctionRefState -> watching -> RoutedBoundary` `Arc` cycle). The caller
  /// still sends `Watch` so any `Terminated` reply routes through a closed
  /// boundary to dead letters (#2624).
  pub(in super::super) fn watch_own(&self, watcher: &ActorRef, target: &ActorRef) {
    let is_self = SharedTables::same_watch_target(watcher, target);
    self.watch.with(|state| {
      if !state.live {
        return;
      }
      if is_self {
        state.watching_self = true;
      } else if !state.watching.iter().any(|watched| SharedTables::same_watch_target(watched, target)) {
        state.watching.push(target.clone());
        self.remote.add(target);
      }
    });
  }

  /// Removes `target` from `FunctionRef::watch` and returns whether an outside
  /// `ActorSystem::watch` still watches `target`.
  pub(in super::super) fn unwatch_own(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    let is_self = SharedTables::same_watch_target(watcher, target);
    let (dropped, still_watched) = self.watch.with(|state| {
      state.watching_self &= !is_self;
      let dropped: Vec<_> =
        state.watching.extract_if(.., |watched| SharedTables::same_watch_target(watched, target)).collect();
      dropped.iter().for_each(|watched| self.remote.remove(watched));
      let still_watched = state.outside_watching.iter().any(|watched| SharedTables::same_watch_target(watched, target));
      (dropped, still_watched)
    });
    drop(dropped);
    still_watched
  }

  /// Returns whether `FunctionRef::watch` currently watches `target`.
  pub(in super::super) fn is_watching_own(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    let is_self = SharedTables::same_watch_target(watcher, target);
    self.watch.with(|state| state.is_watching(target, is_self))
  }

  /// Registers `target` under an outside `ActorSystem::watch`. Returns `true`
  /// when newly registered and the caller should send `Watch` to `target`.
  pub(in super::super) fn watch_outside(&self, target: &ActorRef) -> bool {
    self.watch.with(|state| {
      if !state.live || state.outside_watching.iter().any(|watched| SharedTables::same_watch_target(watched, target)) {
        return false;
      }
      state.outside_watching.push(target.clone());
      self.remote.add(target);
      true
    })
  }

  /// Removes `target` from outside `ActorSystem::watch` and returns whether
  /// `FunctionRef::watch` still watches `target`.
  pub(in super::super) fn unwatch_outside(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    let is_self = SharedTables::same_watch_target(watcher, target);
    let (dropped, still_watched) = self.watch.with(|state| {
      let dropped: Vec<_> =
        state.outside_watching.extract_if(.., |watched| SharedTables::same_watch_target(watched, target)).collect();
      dropped.iter().for_each(|watched| self.remote.remove(watched));
      let still_watched = state.is_watching(target, is_self);
      (dropped, still_watched)
    });
    drop(dropped);
    still_watched
  }

  /// Applies a `Watch(watchee, watcher)` targeting `target` under Pekko's
  /// `FunctionRef` rules (`ActorRef.scala:966-999`).
  pub(in super::super) fn add_watcher(
    &self,
    target: &ActorRef,
    watchee: ActorRef,
    watcher: ActorRef,
  ) -> FunctionWatchOutcome {
    self.watch.with(|state| {
      if !state.live {
        return FunctionWatchOutcome::AnswerTerminated;
      }
      if target.is_function_ref() {
        let watchee_self = &watchee == target;
        let watcher_self = &watcher == target;
        if watchee_self && !watcher_self {
          if !state
            .watched_by
            .iter()
            .any(|(held, held_watcher)| SharedTables::same_watch_target(held, &watchee) && held_watcher == &watcher)
          {
            self.remote.add(&watcher);
            state.watched_by.push((watchee, watcher));
          }
          FunctionWatchOutcome::Done
        } else if !watchee_self && watcher_self {
          FunctionWatchOutcome::WarnExternal
        } else {
          FunctionWatchOutcome::ErrorIllegal
        }
      } else {
        if watchee != watcher
          && !state
            .watched_by
            .iter()
            .any(|(held, held_watcher)| SharedTables::same_watch_target(held, &watchee) && held_watcher == &watcher)
        {
          self.remote.add(&watcher);
          state.watched_by.push((watchee, watcher));
        }
        FunctionWatchOutcome::Done
      }
    })
  }

  /// Applies an `Unwatch(watchee, watcher)` targeting `target` under Pekko's
  /// `FunctionRef` rules (`ActorRef.scala:1001-1026`).
  pub(in super::super) fn remove_watcher(
    &self,
    target: &ActorRef,
    watchee: &ActorRef,
    watcher: &ActorRef,
  ) -> FunctionWatchOutcome {
    let (removed, outcome) = self.watch.with(|state| {
      if !state.live {
        return (Vec::new(), FunctionWatchOutcome::Done);
      }
      if target.is_function_ref() {
        let watchee_self = watchee == target;
        let watcher_self = watcher == target;
        if !watchee_self && watcher_self {
          return (Vec::new(), FunctionWatchOutcome::WarnExternal);
        }
        if !(watchee_self && !watcher_self) {
          return (Vec::new(), FunctionWatchOutcome::ErrorIllegal);
        }
      }
      let mut kept = Vec::with_capacity(state.watched_by.len());
      let mut dropped = Vec::new();
      for pair in mem::take(&mut state.watched_by) {
        if SharedTables::same_watch_target(&pair.0, watchee) && &pair.1 == watcher {
          self.remote.remove(&pair.1);
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      state.watched_by = kept;
      (dropped, FunctionWatchOutcome::Done)
    });
    drop(removed);
    outcome
  }

  /// Inspects and updates watch tables when a `DeathWatchNotification` for
  /// `actor` arrives at this function reference. Returns
  /// `(is_live, through_function_table, had_outside_watch)`.
  pub(in super::super) fn on_death_watch_notification(&self, actor: &ActorRef) -> (bool, bool, bool) {
    let (live, through_function, removed) = self.watch.with(|state| {
      let through_function = state.watching.iter().any(|watched| SharedTables::same_watch_target(watched, actor));
      let position = state.outside_watching.iter().position(|watched| SharedTables::same_watch_target(watched, actor));
      let removed = position.map(|index| state.outside_watching.remove(index));
      removed.iter().for_each(|watched| self.remote.remove(watched));
      (state.live, through_function, removed)
    });
    let had_outside = removed.is_some();
    drop(removed);
    (live, through_function, had_outside)
  }

  /// Atomically marks this function reference stopped and extracts all watches
  /// and watchers to release and notify outside the lock (`Take`).
  pub(crate) fn take_on_stop(&self) -> Option<FunctionStopWatches> {
    self.watch.with(|state| {
      let taken = state.take_on_stop()?;
      let (watching, outside_watching, watched_by) = &taken;
      let watchers = watched_by.iter().map(|(_, watcher)| watcher);
      watching.iter().chain(outside_watching).chain(watchers).for_each(|reference| self.remote.remove(reference));
      Some(taken)
    })
  }

  /// Takes the watchers on the node at `address`, which is gone, and returns them with every
  /// target on it (`ActorRef.scala:936-950`).
  pub(in super::super) fn address_terminated(&self, address: &Address) -> (Vec<(ActorRef, ActorRef)>, Vec<ActorRef>) {
    self.watch.with(|state| {
      let dead: Vec<_> = state.watched_by.extract_if(.., |(_, watcher)| watcher.is_at(address)).collect();
      dead.iter().for_each(|(_, watcher)| self.remote.remove(watcher));
      let targets = state.outside_watching.iter().chain(&state.watching);
      (dead, targets.filter(|target| target.is_at(address)).cloned().collect())
    })
  }
}
