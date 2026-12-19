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

//! Sans-IO remote watcher and remote death-watch coordinator
//! (`RemoteWatcher.scala`, `RemoteDeathWatchSpec.scala`).
//!
//! Sans-IO `RemoteWatcher` state machine (`RemoteWatcher.scala:103-342`).
//!
//! Pure node-tracking, heartbeat-exclusion, single `AddressTerminated` emission,
//! quarantine, recovery, and callback-reentrancy judgments are delegated to
//! `fraktor_remote_kernel_domain::remote_watcher`.

mod death_watch_event;
mod remote_actor_ref_id;
mod remote_death_watch;
mod watch_command;
mod watcher_effect;
mod watcher_stats;

pub use death_watch_event::DeathWatchEvent;
pub use remote_actor_ref_id::RemoteActorRefId;
pub use remote_death_watch::RemoteDeathWatch;
pub use watch_command::WatchCommand;
pub use watcher_effect::WatcherEffect;
pub use watcher_stats::WatcherStats;

use alloc::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  vec::Vec,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::remote_watcher::{
  NodeReachability, RecoveryDecision, ReentrancyDecision, UnreachableDecision, WatchedNodeState,
};

use crate::kernel::failure_detector::{FailureDetector, FailureDetectorRegistry};

/// Sans-IO state machine monitoring remote nodes with watched actors
/// (`RemoteWatcher.scala:103-342`).
pub struct RemoteWatcher<F, D> {
  failure_detector: FailureDetectorRegistry<Address, F, D>,
  watching: BTreeMap<RemoteActorRefId, BTreeSet<RemoteActorRefId>>,
  watchee_by_nodes: BTreeMap<Address, BTreeSet<RemoteActorRefId>>,
  node_states: BTreeMap<Address, WatchedNodeState>,
  address_uids: BTreeMap<Address, u64>,
  emitted_address_terminated: BTreeMap<Address, u32>,
  deferred_commands: VecDeque<WatchCommand>,
  stopped: bool,
  publishing_address_terminated: bool,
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
      emitted_address_terminated: BTreeMap::new(),
      deferred_commands: VecDeque::new(),
      stopped: false,
      publishing_address_terminated: false,
    }
  }

  /// Registers a remote watch `(watchee, watcher)` (`RemoteWatcher.scala:227-247`).
  ///
  /// Commands arriving while `AddressTerminated` is being published are deferred
  /// rather than mutating state reentrantly; commands after [`Self::stop`] are rejected.
  pub fn watch_remote(
    &mut self,
    watchee: RemoteActorRefId,
    watcher: RemoteActorRefId,
  ) -> (ReentrancyDecision, Vec<WatcherEffect>) {
    let decision = ReentrancyDecision::evaluate(self.stopped, self.publishing_address_terminated);
    match decision {
      | ReentrancyDecision::RejectStopped => return (decision, Vec::new()),
      | ReentrancyDecision::DeferDuringPublication => {
        self.deferred_commands.push_back(WatchCommand::Watch { watchee, watcher });
        return (decision, Vec::new());
      },
      | ReentrancyDecision::ApplyImmediately => {},
    }

    let addr = watchee.address().clone();
    if !self.watchee_by_nodes.contains_key(&addr) {
      let current = self.node_state(&addr);
      if current.reachability() == NodeReachability::Unreachable {
        let (recovered, _) = current.mark_reachable();
        self.node_states.insert(addr.clone(), recovered);
        self.failure_detector.remove(&addr);
        self.emitted_address_terminated.remove(&addr);
      }
    }

    let first_watcher_for_watchee = !self.watching.contains_key(&watchee);
    let inserted = self.watching.entry(watchee.clone()).or_default().insert(watcher);
    let mut effects = Vec::new();
    if inserted {
      self.watchee_by_nodes.entry(addr.clone()).or_default().insert(watchee.clone());
      let next_state = self.node_state(&addr).register_watch();
      self.node_states.insert(addr, next_state);
      if first_watcher_for_watchee {
        effects.push(WatcherEffect::SendWatch { watchee });
      }
    }
    (decision, effects)
  }

  /// Removes a remote watch `(watchee, watcher)` (`RemoteWatcher.scala:249-288`).
  ///
  /// Returns `(reentrancy_decision, removed_last_watch_on_node, effects)`.
  pub fn unwatch_remote(
    &mut self,
    watchee: &RemoteActorRefId,
    watcher: &RemoteActorRefId,
  ) -> (ReentrancyDecision, bool, Vec<WatcherEffect>) {
    let decision = ReentrancyDecision::evaluate(self.stopped, self.publishing_address_terminated);
    match decision {
      | ReentrancyDecision::RejectStopped => return (decision, false, Vec::new()),
      | ReentrancyDecision::DeferDuringPublication => {
        self.deferred_commands.push_back(WatchCommand::Unwatch { watchee: watchee.clone(), watcher: watcher.clone() });
        return (decision, false, Vec::new());
      },
      | ReentrancyDecision::ApplyImmediately => {},
    }

    let Some(watchers) = self.watching.get_mut(watchee) else {
      return (decision, false, Vec::new());
    };
    if !watchers.remove(watcher) {
      return (decision, false, Vec::new());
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

    let prev = self.node_state(&addr);
    let (next_state, removed_last) = prev.unregister_watch();
    self.node_states.insert(addr.clone(), next_state);
    if removed_last {
      self.cleanup_unwatched_node(&addr, prev.reachability());
    }
    (decision, removed_last, effects)
  }

  /// Emits heartbeats for all eligible watched nodes (`RemoteWatcher.scala:305-318`).
  pub fn heartbeat_tick(&mut self) -> Vec<WatcherEffect> {
    let mut effects = Vec::new();
    for (addr, state) in &self.node_states {
      if state.should_send_heartbeat(self.stopped, self.publishing_address_terminated) {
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
    if self.stopped || !self.watchee_by_nodes.contains_key(from) {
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
    if !self.stopped && self.watchee_by_nodes.contains_key(address) && !self.failure_detector.is_monitoring(address) {
      self.failure_detector.heartbeat(address.clone());
      true
    } else {
      false
    }
  }

  /// Scans all watched nodes against the failure detector and reaps unreachable nodes
  /// (`RemoteWatcher.scala:195-203`).
  ///
  /// Like Pekko, one sweep reaps every unavailable node, so a single publication can cover
  /// several `AddressTerminated` events.
  pub fn reap_unreachable(&mut self) -> Vec<WatcherEffect> {
    if self.stopped || self.publishing_address_terminated {
      return Vec::new();
    }
    let unavailable: Vec<Address> =
      self.watchee_by_nodes.keys().filter(|addr| !self.failure_detector.is_available(addr)).cloned().collect();
    let mut effects = Vec::new();
    for addr in unavailable {
      let known_uid = self.address_uids.get(&addr).copied();
      effects.extend(self.mark_node_unreachable(&addr, known_uid).1);
    }
    effects
  }

  /// Marks `address` unreachable via the domain state machine, emitting `Quarantine`
  /// and `PublishAddressTerminated` at most once per unreachable transition.
  ///
  /// Returns `None` without changing state once stopped or while a publication is in progress.
  pub fn reap_node_unreachable(
    &mut self,
    address: &Address,
    known_uid: Option<u64>,
  ) -> Option<(UnreachableDecision, Vec<WatcherEffect>)> {
    if self.stopped || self.publishing_address_terminated {
      return None;
    }
    Some(self.mark_node_unreachable(address, known_uid))
  }

  fn mark_node_unreachable(
    &mut self,
    address: &Address,
    known_uid: Option<u64>,
  ) -> (UnreachableDecision, Vec<WatcherEffect>) {
    let (next_state, decision) = self.node_state(address).mark_unreachable(known_uid.is_some());
    self.node_states.insert(address.clone(), next_state);
    let mut effects = Vec::new();
    if decision.emits_address_terminated() {
      let count = self.emitted_address_terminated.entry(address.clone()).or_insert(0);
      *count = count.saturating_add(1);
      self.publishing_address_terminated = true;
      effects.push(WatcherEffect::Quarantine { address: address.clone(), uid: known_uid, harmless: false });
      effects.push(WatcherEffect::PublishAddressTerminated { address: address.clone() });
    }
    (decision, effects)
  }

  /// Completes an in-progress `AddressTerminated` publication and returns any deferred commands.
  pub fn finish_address_terminated_publication(&mut self) -> Vec<WatchCommand> {
    self.publishing_address_terminated = false;
    self.deferred_commands.drain(..).collect()
  }

  /// Seals `address` as quarantined, blocking future recovery and heartbeats.
  ///
  /// Does nothing once stopped.
  pub fn quarantine_node(&mut self, address: &Address) {
    if self.stopped {
      return;
    }
    let next_state = self.node_state(address).mark_quarantined();
    self.node_states.insert(address.clone(), next_state);
  }

  /// Marks `address` reachable again if it has not been quarantined.
  ///
  /// Returns `None` without changing state once stopped.
  pub fn recover_reachable(&mut self, address: &Address) -> Option<RecoveryDecision> {
    if self.stopped {
      return None;
    }
    let (next_state, decision) = self.node_state(address).mark_reachable();
    self.node_states.insert(address.clone(), next_state);
    if decision.cleared_unreachable() {
      self.emitted_address_terminated.remove(address);
      self.failure_detector.remove(address);
    }
    Some(decision)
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
    let prev_reach = self.node_state(&addr).reachability();
    let mut state = self.node_state(&addr);
    for _ in 0..removed_watchers.len() {
      let (next, removed_last) = state.unregister_watch();
      state = next;
      removed_last_any |= removed_last;
    }
    self.node_states.insert(addr.clone(), state);
    if removed_last_any {
      self.cleanup_unwatched_node(&addr, prev_reach);
    }
    effects
  }

  /// Stops the watcher and clears pending publication state (`RemoteWatcher.scala:146-150`).
  pub fn stop(&mut self) {
    self.stopped = true;
    self.publishing_address_terminated = false;
    self.deferred_commands.clear();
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

  /// Returns `true` when [`Self::stop`] has been called.
  #[must_use]
  pub const fn is_stopped(&self) -> bool {
    self.stopped
  }

  /// Returns `true` while an `AddressTerminated` publication is in progress.
  #[must_use]
  pub const fn is_publishing_address_terminated(&self) -> bool {
    self.publishing_address_terminated
  }

  /// Number of watch/unwatch commands deferred during the current publication.
  #[must_use]
  pub fn deferred_command_count(&self) -> usize {
    self.deferred_commands.len()
  }

  /// Number of `AddressTerminated` events currently recorded for `address`.
  #[must_use]
  pub fn emitted_address_terminated_count(&self, address: &Address) -> u32 {
    self.emitted_address_terminated.get(address).copied().unwrap_or(0)
  }

  fn cleanup_unwatched_node(&mut self, addr: &Address, prev_reachability: NodeReachability) {
    self.watchee_by_nodes.remove(addr);
    self.address_uids.remove(addr);
    self.failure_detector.remove(addr);
    if !prev_reachability.is_quarantined() {
      self.emitted_address_terminated.remove(addr);
    }
  }
}
