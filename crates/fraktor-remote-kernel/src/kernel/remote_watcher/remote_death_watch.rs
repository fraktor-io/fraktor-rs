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

//! Sans-IO remote death-watch coordinator bridging [`RemoteWatcher`] with local watch
//! subscriptions and remote `Identify` resolution (`RemoteDeathWatchSpec.scala:70-121`).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec::Vec,
};

use fraktor_actor_kernel_domain::actor::Address;

use super::{DeathWatchEvent, RemoteActorRefId, RemoteWatcher, WatcherEffect};
use crate::kernel::failure_detector::{FailureDetector, FailureDetectorRegistry};

#[cfg(test)]
#[path = "remote_death_watch_test.rs"]
mod tests;

/// Coordinates remote death-watch subscriptions and `Identify` requests over [`RemoteWatcher`].
pub struct RemoteDeathWatch<F, D> {
  watcher: RemoteWatcher<F, D>,
  local_watches: BTreeMap<Address, BTreeSet<(RemoteActorRefId, RemoteActorRefId)>>,
  pending_identifies: BTreeMap<Address, Vec<String>>,
}

impl<F, D> RemoteDeathWatch<F, D>
where
  F: FnMut() -> D,
  D: FailureDetector,
{
  /// Creates a new `RemoteDeathWatch` backed by `failure_detector`.
  #[must_use]
  pub const fn new(failure_detector: FailureDetectorRegistry<Address, F, D>) -> Self {
    Self {
      watcher: RemoteWatcher::new(failure_detector),
      local_watches: BTreeMap::new(),
      pending_identifies: BTreeMap::new(),
    }
  }

  /// Borrows the underlying [`RemoteWatcher`].
  #[must_use]
  pub const fn watcher(&self) -> &RemoteWatcher<F, D> {
    &self.watcher
  }

  /// Removes the watch of `watchee` by `watcher`, forwarding to [`RemoteWatcher::unwatch_remote`].
  pub fn unwatch(&mut self, watchee: &RemoteActorRefId, watcher: &RemoteActorRefId) -> Vec<WatcherEffect> {
    let addr = watchee.address();
    if let Some(bindings) = self.local_watches.get_mut(addr) {
      bindings.remove(&(watcher.clone(), watchee.clone()));
      if bindings.is_empty() {
        self.local_watches.remove(addr);
      }
    }
    self.watcher.unwatch_remote(watchee, watcher).2
  }

  /// Runs [`RemoteWatcher::receive_heartbeat_rsp`].
  pub fn receive_heartbeat_rsp(&mut self, from: &Address, uid: u64) -> Vec<WatcherEffect> {
    self.watcher.receive_heartbeat_rsp(from, uid)
  }

  /// Handles a remote `DeathWatchNotification` for `watchee`, notifying its local watchers.
  pub fn terminated(&mut self, watchee: &RemoteActorRefId, existence_confirmed: bool) -> Vec<DeathWatchEvent> {
    if let Some(bindings) = self.local_watches.get_mut(watchee.address()) {
      bindings.retain(|(_, bound)| bound != watchee);
      if bindings.is_empty() {
        self.local_watches.remove(watchee.address());
      }
    }
    let mut events = Vec::new();
    for effect in self.watcher.terminated(watchee, existence_confirmed, false) {
      if let WatcherEffect::NotifyTerminated { watcher, watchee, existence_confirmed, address_terminated } = effect {
        events.push(DeathWatchEvent::Terminated { watcher, watchee, existence_confirmed, address_terminated });
      }
    }
    events
  }

  /// Runs [`RemoteWatcher::heartbeat_tick`].
  pub fn heartbeat_tick(&mut self) -> Vec<WatcherEffect> {
    self.watcher.heartbeat_tick()
  }

  /// Runs [`RemoteWatcher::trigger_first_heartbeat`].
  pub fn trigger_first_heartbeat(&mut self, address: &Address) -> bool {
    self.watcher.trigger_first_heartbeat(address)
  }

  /// Watches `watchee` on behalf of `watcher`, forwarding to [`RemoteWatcher::watch_remote`].
  pub fn watch(&mut self, watchee: RemoteActorRefId, watcher: RemoteActorRefId) -> Vec<WatcherEffect> {
    let addr = watchee.address().clone();
    self.local_watches.entry(addr).or_default().insert((watcher.clone(), watchee.clone()));
    let (_, effects) = self.watcher.watch_remote(watchee, watcher);
    effects
  }

  /// Records a pending `Identify(correlation_id)` sent toward `target`.
  pub fn send_identify(&mut self, target: &RemoteActorRefId, correlation_id: impl Into<String>) {
    self.pending_identifies.entry(target.address().clone()).or_default().push(correlation_id.into());
  }

  /// Completes the pending `Identify(correlation_id)` sent toward `from` with the remote
  /// `ActorIdentity` reply.
  ///
  /// Pekko answers each `Identify` once, so a completed request is no longer answered by
  /// [`Self::handle_unknown_host`]. Returns `None` for a reply that matches no pending request.
  pub fn receive_actor_identity(
    &mut self,
    from: &Address,
    correlation_id: &str,
    actor_ref: Option<RemoteActorRefId>,
  ) -> Option<DeathWatchEvent> {
    let correlations = self.pending_identifies.get_mut(from)?;
    let index = correlations.iter().position(|pending| pending == correlation_id)?;
    let correlation_id = correlations.remove(index);
    if correlations.is_empty() {
      self.pending_identifies.remove(from);
    }
    Some(DeathWatchEvent::ActorIdentity { correlation_id, actor_ref })
  }

  /// Runs [`RemoteWatcher::reap_unreachable`] and translates `Quarantine` /
  /// `PublishAddressTerminated` effects into [`DeathWatchEvent`] notifications.
  pub fn reap_unreachable(&mut self) -> Vec<DeathWatchEvent> {
    let effects = self.watcher.reap_unreachable();
    let mut events = Vec::new();
    for effect in effects {
      match effect {
        | WatcherEffect::Quarantine { address, uid: None, .. } => {
          events.push(DeathWatchEvent::DetectedUnreachable { address: address.clone() });
          events.push(DeathWatchEvent::QuarantineIgnoredUnknownUid { address });
        },
        | WatcherEffect::Quarantine { address, uid: Some(uid), .. } => {
          events.push(DeathWatchEvent::DetectedUnreachable { address: address.clone() });
          events.push(DeathWatchEvent::Quarantine { address, uid });
        },
        | WatcherEffect::PublishAddressTerminated { address } => {
          events.extend(self.deliver_address_terminated(&address));
        },
        | _ => {},
      }
    }
    // Publication starts and ends inside this call and the watcher is only reachable through
    // `&mut self`, so no watch or unwatch can be deferred while it is in progress.
    let deferred = self.watcher.finish_address_terminated_publication();
    debug_assert!(deferred.is_empty(), "RemoteDeathWatch never defers watch commands");
    events
  }

  /// Handles transport / DNS resolution failure (`UnknownHost`) for `address`.
  ///
  /// Delivers `Terminated` to local watchers of actors on `address` and replies with
  /// `ActorIdentity(None)` for pending `Identify` requests targeting `address`.
  pub fn handle_unknown_host(&mut self, address: &Address) -> Vec<DeathWatchEvent> {
    let mut events = self.deliver_address_terminated(address);
    if let Some(correlations) = self.pending_identifies.remove(address) {
      for correlation_id in correlations {
        events.push(DeathWatchEvent::ActorIdentity { correlation_id, actor_ref: None });
      }
    }
    events
  }

  fn deliver_address_terminated(&mut self, address: &Address) -> Vec<DeathWatchEvent> {
    let mut events = Vec::new();
    if let Some(bindings) = self.local_watches.remove(address) {
      for (watcher, watchee) in bindings {
        let _ignored = self.watcher.terminated(&watchee, false, true);
        events.push(DeathWatchEvent::Terminated {
          watcher,
          watchee,
          existence_confirmed: false,
          address_terminated: true,
        });
      }
    }
    events
  }
}
