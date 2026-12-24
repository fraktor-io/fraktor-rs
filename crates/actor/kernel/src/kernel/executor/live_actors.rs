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

//! The `/temp` virtual path container of one system.
//!
//! Mirrors Pekko's `VirtualPathContainer` (`ActorRef.scala:735-805`): temporary
//! reply addresses under `/temp` live here, held weakly so an unreachable reply
//! address is released and swept on later registrations. Live actors and
//! function references live in each parent's own
//! [`ChildrenHub`](super::children::ChildrenHub) instead of a system-wide tree.

use alloc::collections::BTreeMap;
use alloc::string::String;
#[cfg(feature = "blocking-api")]
use alloc::vec::Vec;
use core::mem;

use crate::kernel::actor::actor_ref::{ActorRef, WeakActorRef};
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "live_actors_test.rs"]
mod tests;

/// The smallest size of the `/temp` table at which a registration sweeps it.
#[cfg(feature = "blocking-api")]
const TEMP_SWEEP_MIN: usize = 64;

#[derive(Default)]
struct ActorTreeState {
  /// The temporary actors under `/temp`, by name, as the children of
  /// Pekko's `VirtualPathContainer` (`ActorRef.scala:735-805`). Held weakly:
  /// a reply address that no handle reaches any more can take no reply.
  temp_children: BTreeMap<String, WeakActorRef>,
  /// The size of `temp_children` at which a registration sweeps it next.
  #[cfg(feature = "blocking-api")]
  temp_sweep_at: usize,
}

impl ActorTreeState {
  /// Takes out the temporary actors that no handle reaches any more, once
  /// the table has grown to twice its size after the last sweep, so that a
  /// registration costs amortized constant time.
  #[cfg(feature = "blocking-api")]
  fn release_gone_temp_actors(&mut self) -> Vec<WeakActorRef> {
    if self.temp_children.len() < self.temp_sweep_at {
      return Vec::new();
    }
    let gone: Vec<String> =
      self.temp_children.iter().filter(|(_, weak)| weak.is_gone()).map(|(name, _)| name.clone()).collect();
    let released = gone.iter().filter_map(|name| self.temp_children.remove(name)).collect();
    self.temp_sweep_at = (self.temp_children.len() * 2).max(TEMP_SWEEP_MIN);
    released
  }
}

/// The `/temp` container of one system (Pekko's `VirtualPathContainer`).
///
/// Temporary ask repliers register under `/temp/<name>` so `ActorSelection`
/// and `resolve_actor_ref` can reach them without retaining them strongly.
/// Actor parent-child relationships live directly in each parent's
/// [`ChildrenHub`](super::children::ChildrenHub).
pub(crate) struct ActorTree {
  state: LockCell<ActorTreeState>,
}

impl ActorTree {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self { state: LockCell::new(locks.new_lock(), "ActorTree::state", ActorTreeState::default()) }
  }

  /// Registers `actor` as the temporary actor `name` under `/temp`, and
  /// forgets the ones that no handle reaches any more.
  ///
  /// Mirrors `LocalActorRefProvider.registerTempActor`
  /// (`ActorRefProvider.scala:610-613`). [`TempActorRegistration`] is the
  /// only caller.
  ///
  /// [`TempActorRegistration`]: crate::kernel::executor::guardian::TempActorRegistration
  #[cfg(feature = "blocking-api")]
  pub(crate) fn register_temp_actor(&self, name: String, actor: WeakActorRef) {
    let released = self.state.with(|state| {
      let mut released = state.release_gone_temp_actors();
      released.extend(state.temp_children.insert(name, actor));
      released
    });
    drop(released);
  }

  /// Forgets the temporary actor `name` under `/temp` while it is `actor`.
  ///
  /// Mirrors `LocalActorRefProvider.unregisterTempActor`
  /// (`ActorRefProvider.scala:615-618`).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn unregister_temp_actor(&self, name: &str, actor: &WeakActorRef) {
    let removed = self.state.with(|state| match state.temp_children.get(name) {
      | Some(registered) if registered.same_actor(actor) => state.temp_children.remove(name),
      | _ => None,
    });
    drop(removed);
  }

  /// Returns the temporary actor `name` under `/temp`, if it is registered
  /// and some handle still reaches it.
  ///
  /// Mirrors `VirtualPathContainer.getChild(name)` (`ActorRef.scala:805`):
  /// the name is matched as it is, without splitting a `#uid` off.
  pub(crate) fn temp_actor(&self, name: &str) -> Option<ActorRef> {
    let weak = self.state.with(|state| state.temp_children.get(name).cloned())?;
    weak.upgrade()
  }

  /// Forgets every temporary actor, for a system that terminates.
  pub(crate) fn clear(&self) {
    let cleared = self.state.with(mem::take);
    drop(cleared);
  }
}
