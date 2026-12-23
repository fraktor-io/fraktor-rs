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

//! Pure per-node watched-count and reachability state machine for `RemoteWatcher`
//! (`RemoteWatcher.scala:60-61,152-288`).

use super::{NodeReachability, UnreachableDecision};

/// Pure value object tracking watched-actor count and reachability status for one remote node.
///
/// Matches Pekko v2.0.0 `RemoteWatcher` invariants:
/// - Nodes with `watched_count == 0` are excluded from heartbeats.
/// - Transitioning a watched node from `Reachable` to `Unreachable` emits `AddressTerminated`
///   exactly once and optionally triggers quarantine when a peer UID is known.
/// - An `Unreachable` node stays so, even after its last watch is removed, until the first watch
///   that follows (`watchNode`, `RemoteWatcher.scala:239-247`). Nothing else makes it `Reachable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchedNodeState {
  watched_count: u32,
  reachability: NodeReachability,
}

impl WatchedNodeState {
  /// Constructs an unwatched, reachable node state.
  #[must_use]
  pub const fn new() -> Self {
    Self { watched_count: 0, reachability: NodeReachability::Reachable }
  }

  /// Number of currently watched remote actors on this node.
  #[must_use]
  pub const fn watched_count(&self) -> u32 {
    self.watched_count
  }

  /// Current reachability status of this node.
  #[must_use]
  pub const fn reachability(&self) -> NodeReachability {
    self.reachability
  }

  /// Returns `true` iff this node should receive a heartbeat tick.
  ///
  /// Zero-watched nodes, unreachable nodes, stopped watchers, and watchers currently publishing
  /// `AddressTerminated` are excluded.
  #[must_use]
  pub const fn should_send_heartbeat(&self, watcher_stopped: bool, publishing_address_terminated: bool) -> bool {
    !watcher_stopped
      && !publishing_address_terminated
      && self.watched_count > 0
      && matches!(self.reachability, NodeReachability::Reachable)
  }

  /// Registers a watch on a remote actor hosted on this node.
  ///
  /// The first watch forgets that the node was unreachable; a further one does not.
  #[must_use]
  pub const fn register_watch(&self) -> Self {
    let reachability = if self.watched_count == 0 { NodeReachability::Reachable } else { self.reachability };
    Self { watched_count: self.watched_count.saturating_add(1), reachability }
  }

  /// Removes a watch on a remote actor hosted on this node.
  ///
  /// Returns `(next_state, removed_last_watch)`. The reachability does not change.
  #[must_use]
  pub const fn unregister_watch(&self) -> (Self, bool) {
    if self.watched_count == 0 {
      (*self, false)
    } else {
      let watched_count = self.watched_count - 1;
      (Self { watched_count, reachability: self.reachability }, watched_count == 0)
    }
  }

  /// Evaluates an unreachable detection from the failure detector reaper.
  ///
  /// Emits `AddressTerminated` at most once per unreachable transition of a watched node.
  #[must_use]
  pub const fn mark_unreachable(&self, has_known_uid: bool) -> (Self, UnreachableDecision) {
    if self.watched_count == 0 {
      return (*self, UnreachableDecision::IgnoredUnwatched);
    }
    match self.reachability {
      | NodeReachability::Reachable => (
        Self { watched_count: self.watched_count, reachability: NodeReachability::Unreachable },
        UnreachableDecision::EmitAddressTerminated { trigger_quarantine: has_known_uid },
      ),
      | NodeReachability::Unreachable => (*self, UnreachableDecision::AlreadyUnreachable),
    }
  }
}

impl Default for WatchedNodeState {
  fn default() -> Self {
    Self::new()
  }
}
