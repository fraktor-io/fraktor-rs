// SPDX-License-Identifier: Apache-2.0

//! Bounded tracking of pending `ask` reply handles per edge actor target.

use std::collections::{HashMap, VecDeque};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::message::EdgeActorId;

/// Tracks temporary `ask` reply handles waiting for a response from an edge device.
pub(crate) struct PendingAsks {
  max_per_target: usize,
  waiters: HashMap<EdgeActorId, VecDeque<ActorRef>>,
}

impl PendingAsks {
  /// Creates a tracker bounded by the profile's in-flight and offline capacity.
  pub(crate) fn new(profile: EdgeProfile) -> Self {
    let max_per_target = usize::from(profile.initial_credits()) + usize::from(profile.max_offline_queue());
    Self { max_per_target: max_per_target.max(1), waiters: HashMap::new() }
  }

  /// Tells whether `sender` is a temporary `ask` reply handle created by `ActorRef::ask`.
  pub(crate) fn is_ask_sender(sender: &ActorRef) -> bool {
    sender.path().to_string_without_address().starts_with("/temp/")
  }

  /// Records `sender` if it is a temporary `ask` reply handle.
  pub(crate) fn register_if_ask(&mut self, target: EdgeActorId, sender: ActorRef) {
    if !Self::is_ask_sender(&sender) {
      return;
    }
    let queue = self.waiters.entry(target).or_default();
    while queue.front().is_some_and(ActorRef::is_terminated) {
      queue.pop_front();
    }
    if queue.len() >= self.max_per_target {
      queue.pop_front();
    }
    queue.push_back(sender);
  }

  /// Removes and returns the oldest still-live `ask` reply handle waiting for `target`.
  pub(crate) fn take_live(&mut self, target: EdgeActorId) -> Option<ActorRef> {
    let queue = self.waiters.get_mut(&target)?;
    let found = loop {
      match queue.pop_front() {
        | Some(waiter) if !waiter.is_terminated() => break Some(waiter),
        | Some(_) => {},
        | None => break None,
      }
    };
    if queue.is_empty() {
      self.waiters.remove(&target);
    }
    found
  }

  /// Releases all pending reply handles.
  pub(crate) fn clear(&mut self) {
    self.waiters.clear();
  }
}
