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

//! Remote watch system actor, state machine and death-watch coordinator
//! (`RemoteWatcher.scala`, `RemoteDeathWatchSpec.scala`).
//!
//! [`RemoteWatcherActor`] runs the timers and dispatches messages to [`RemoteWatcher`]. The
//! provider supplies a [`WatcherEffectSink`] to perform each operation in mailbox order.
//!
//! Pure node-tracking, heartbeat-exclusion, single `AddressTerminated` emission,
//! and reachability judgments are delegated to
//! `fraktor_remote_domain::remote_watcher`.

mod death_watch_event;
mod expected_first_heartbeat;
pub mod heartbeat_message;
mod heartbeat_tick;
mod reap_unreachable_tick;
mod remote_actor_ref_id;
mod remote_death_watch;
mod remote_watcher_actor;
mod remote_watcher_settings;
mod unwatch_remote;
mod watch_remote;
mod watcher_effect;
mod watcher_effect_sink;
mod watcher_stats;
mod watcher_stats_query;

pub use death_watch_event::DeathWatchEvent;
pub use expected_first_heartbeat::ExpectedFirstHeartbeat;
pub use heartbeat_tick::HeartbeatTick;
pub use reap_unreachable_tick::ReapUnreachableTick;
pub use remote_actor_ref_id::RemoteActorRefId;
pub use remote_death_watch::RemoteDeathWatch;
pub use remote_watcher_actor::RemoteWatcherActor;
pub use remote_watcher_settings::RemoteWatcherSettings;
pub use unwatch_remote::UnwatchRemote;
pub use watch_remote::WatchRemote;
pub use watcher_effect::WatcherEffect;
pub use watcher_effect_sink::WatcherEffectSink;
pub use watcher_stats::WatcherStats;
pub use watcher_stats_query::WatcherStatsQuery;

#[cfg(test)]
#[path = "remote_watcher_test.rs"]
mod tests;

use alloc::{
  collections::{BTreeMap, BTreeSet},
  vec::Vec,
};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::remote_watcher::WatchedNodeState;

use crate::kernel::failure_detector::{FailureDetector, FailureDetectorRegistry};

/// Sans-IO state machine monitoring remote nodes with watched actors
/// (`RemoteWatcher.scala:103-342`).
///
/// Each method handles one message of the Pekko actor. The caller runs the returned effects in their
/// order before it calls the next method, as the actor finishes one message before the next one. The
/// caller drops the watcher when the actor would stop.
pub struct RemoteWatcher<F, D> {
  failure_detector: FailureDetectorRegistry<Address, F, D>,
  watching: BTreeMap<RemoteActorRefId, BTreeSet<RemoteActorRefId>>,
  watchee_by_nodes: BTreeMap<Address, BTreeSet<RemoteActorRefId>>,
  node_states: BTreeMap<Address, WatchedNodeState>,
  address_uids: BTreeMap<Address, u64>,
}

impl<F, D> RemoteWatcher<F, D>
where
  F: FnMut() -> D,
  D: FailureDetector,
{
  /// Creates a new `RemoteWatcher` backed by `failure_detector`.
  #[must_use]
  pub const fn new(failure_detector: FailureDetectorRegistry<Address, F, D>) -> Self {
    Self {
      failure_detector,
      watching: BTreeMap::new(),
      watchee_by_nodes: BTreeMap::new(),
      node_states: BTreeMap::new(),
      address_uids: BTreeMap::new(),
    }
  }

  /// Registers a remote watch `(watchee, watcher)` (`RemoteWatcher.scala:227-247`).
  pub fn watch_remote(&mut self, watchee: RemoteActorRefId, watcher: RemoteActorRefId) -> Vec<WatcherEffect> {
    let addr = watchee.address().clone();
    if !self.watchee_by_nodes.contains_key(&addr) && self.node_state(&addr).reachability().is_unreachable() {
      // The first watch after the node was unreachable: `register_watch` below makes it reachable.
      self.failure_detector.remove(&addr);
    }

    let first_watcher_for_watchee = !self.watching.contains_key(&watchee);
    let inserted = self.watching.entry(watchee.clone()).or_default().insert(watcher);
    let mut effects = Vec::new();
    if inserted {
      self.watchee_by_nodes.entry(addr.clone()).or_default().insert(watchee.clone());
      let next_state = self.node_state(&addr).register_watch();
      self.set_node_state(&addr, next_state);
      if first_watcher_for_watchee {
        effects.push(WatcherEffect::SendWatch { watchee });
      }
    }
    effects
  }

  /// Removes a remote watch `(watchee, watcher)` (`RemoteWatcher.scala:249-288`).
  ///
  /// Returns `(removed_last_watch_on_node, effects)`.
  pub fn unwatch_remote(
    &mut self,
    watchee: &RemoteActorRefId,
    watcher: &RemoteActorRefId,
  ) -> (bool, Vec<WatcherEffect>) {
    let Some(watchers) = self.watching.get_mut(watchee) else {
      return (false, Vec::new());
    };
    if !watchers.remove(watcher) {
      return (false, Vec::new());
    }

    let mut effects = Vec::new();
    let addr = watchee.address().clone();
    if watchers.is_empty() {
      self.watching.remove(watchee);
      effects.push(WatcherEffect::SendUnwatch { watchee: watchee.clone() });
      if let Some(watchees) = self.watchee_by_nodes.get_mut(&addr) {
        watchees.remove(watchee);
        if watchees.is_empty() {
          self.watchee_by_nodes.remove(&addr);
        }
      }
    }

    let (next_state, removed_last) = self.node_state(&addr).unregister_watch();
    self.set_node_state(&addr, next_state);
    if removed_last {
      self.cleanup_unwatched_node(&addr);
    }
    (removed_last, effects)
  }

  /// Emits heartbeats for all eligible watched nodes (`RemoteWatcher.scala:305-318`).
  pub fn heartbeat_tick(&mut self) -> Vec<WatcherEffect> {
    let mut effects = Vec::new();
    for (addr, state) in &self.node_states {
      if state.should_send_heartbeat() {
        if !self.failure_detector.is_monitoring(addr) {
          effects.push(WatcherEffect::ScheduleExpectedFirstHeartbeat { address: addr.clone() });
        }
        effects.push(WatcherEffect::SendHeartbeat { address: addr.clone() });
      }
    }
    effects
  }

  /// Handles an `ArteryHeartbeatRsp(uid)` from `from` (`RemoteWatcher.scala:179-193`).
  pub fn receive_heartbeat_rsp(&mut self, from: &Address, uid: u64) -> Vec<WatcherEffect> {
    if !self.watchee_by_nodes.contains_key(from) {
      return Vec::new();
    }
    if !self.node_state(from).reachability().is_reachable() {
      return Vec::new();
    }

    let mut effects = Vec::new();
    if self.address_uids.get(from).copied() != Some(uid) {
      if let Some(watchees) = self.watchee_by_nodes.get(from) {
        for watchee in watchees {
          effects.push(WatcherEffect::ReWatch { watchee: watchee.clone() });
        }
      }
      self.address_uids.insert(from.clone(), uid);
    }
    self.failure_detector.heartbeat(from.clone());
    effects
  }

  /// Handles an `ExpectedFirstHeartbeat(address)` timer (`RemoteWatcher.scala:320-324`).
  pub fn trigger_first_heartbeat(&mut self, address: &Address) -> bool {
    if self.watchee_by_nodes.contains_key(address) && !self.failure_detector.is_monitoring(address) {
      self.failure_detector.heartbeat(address.clone());
      true
    } else {
      false
    }
  }

  /// Scans all watched nodes against the failure detector and reaps unreachable nodes
  /// (`RemoteWatcher.scala:195-203`).
  ///
  /// Like Pekko, one sweep reaps every unavailable node, and reports each at most once until a first
  /// watch makes it reachable again.
  pub fn reap_unreachable(&mut self) -> Vec<WatcherEffect> {
    let unavailable: Vec<Address> =
      self.watchee_by_nodes.keys().filter(|addr| !self.failure_detector.is_available(addr)).cloned().collect();
    let mut effects = Vec::new();
    for address in unavailable {
      let uid = self.address_uids.get(&address).copied();
      let (next_state, decision) = self.node_state(&address).mark_unreachable(uid.is_some());
      if decision.emits_address_terminated() {
        self.set_node_state(&address, next_state);
        effects.push(WatcherEffect::Quarantine { address: address.clone(), uid, harmless: false });
        effects.push(WatcherEffect::PublishAddressTerminated { address });
      }
    }
    effects
  }

  /// Handles `Terminated(watchee)` (`RemoteWatcher.scala:290-303`).
  pub fn terminated(
    &mut self,
    watchee: &RemoteActorRefId,
    existence_confirmed: bool,
    address_terminated: bool,
  ) -> Vec<WatcherEffect> {
    let mut effects = Vec::new();
    let removed_watchers = self.watching.remove(watchee).unwrap_or_default();
    if !address_terminated {
      for watcher in &removed_watchers {
        effects.push(WatcherEffect::NotifyTerminated {
          watcher: watcher.clone(),
          watchee: watchee.clone(),
          existence_confirmed,
          address_terminated,
        });
      }
    }

    let addr = watchee.address().clone();
    if let Some(watchees) = self.watchee_by_nodes.get_mut(&addr) {
      watchees.remove(watchee);
      if watchees.is_empty() {
        self.watchee_by_nodes.remove(&addr);
      }
    }

    let mut removed_last_any = false;
    let mut state = self.node_state(&addr);
    for _ in 0..removed_watchers.len() {
      let (next, removed_last) = state.unregister_watch();
      state = next;
      removed_last_any |= removed_last;
    }
    self.set_node_state(&addr, state);
    if removed_last_any {
      self.cleanup_unwatched_node(&addr);
    }
    effects
  }

  /// Current active watch statistics (`RemoteWatcher.scala:164-173`).
  #[must_use]
  pub fn stats(&self) -> WatcherStats {
    let watching = self.watching.values().map(BTreeSet::len).sum();
    WatcherStats::counts(watching, self.watchee_by_nodes.len())
  }

  /// Domain state for `address` (defaults to unwatched and reachable).
  #[must_use]
  pub fn node_state(&self, address: &Address) -> WatchedNodeState {
    self.node_states.get(address).copied().unwrap_or_default()
  }

  /// Keeps the state of a node only while it is watched or unreachable, as `watcheeByNodes` and
  /// `unreachable` do (`RemoteWatcher.scala:130-137`).
  fn set_node_state(&mut self, address: &Address, state: WatchedNodeState) {
    if state == WatchedNodeState::new() {
      self.node_states.remove(address);
    } else {
      self.node_states.insert(address.clone(), state);
    }
  }

  fn cleanup_unwatched_node(&mut self, addr: &Address) {
    self.watchee_by_nodes.remove(addr);
    self.address_uids.remove(addr);
    self.failure_detector.remove(addr);
  }
}
