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

//! Who is told that a remote node is gone.

use alloc::{collections::BTreeMap, vec::Vec};
use core::mem;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, WeakActorRef},
    death_watch::AddressTerminated,
  },
  executor::cell::RemoteReferences,
  message::Message,
  sync::LockCell,
};

#[cfg(test)]
#[path = "address_terminated_topic_test.rs"]
mod tests;

/// The watchers of remote references, and the watched actors that remote references watch.
///
/// Mirrors Pekko's internal `AddressTerminatedTopic` (`event/AddressTerminatedTopic.scala:51-71`),
/// which is an extension there and part of the system here. The remote and the cluster watcher
/// publish to it and need not know who watches.
///
/// It keeps nobody alive. An entry goes with the last remote reference of its actor, and a
/// publication drops one whose actor is gone.
pub(crate) struct AddressTerminatedTopic {
  subscribers: LockCell<BTreeMap<(u64, u32), WeakActorRef>>,
}

impl AddressTerminatedTopic {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    let subscribers = LockCell::new(locks.new_lock(), "AddressTerminatedTopic::subscribers", BTreeMap::new());
    Self { subscribers }
  }

  /// Subscribes `actor` if it has remote references, and unsubscribes it if it has none.
  ///
  /// `references` is read inside the lock. So of two threads that change the watches of one
  /// actor, the one that comes here last sees both changes, in whatever order they come.
  pub(crate) fn maintain(&self, actor: &ActorRef, references: &RemoteReferences) {
    let weak = actor.downgrade();
    let dropped = self.subscribers.with(|subscribers| {
      if references.is_any() {
        subscribers.insert(actor.key(), weak)
      } else {
        subscribers.remove(&actor.key())
      }
    });
    drop(dropped);
  }

  /// Tells every subscriber that the node at `address` is gone, outside the lock.
  pub(crate) fn publish(&self, address: Address) {
    let mut reached = Vec::new();
    self.subscribers.with(|subscribers| {
      subscribers.retain(|_, subscriber| {
        let actor = subscriber.upgrade();
        let is_there = actor.is_some();
        reached.extend(actor);
        is_there
      });
    });
    let message = Message::new(AddressTerminated::new(address));
    for subscriber in reached {
      subscriber.send_message(message.clone(), subscriber.no_sender());
    }
  }

  /// Forgets every subscriber, when the system has ended.
  pub(crate) fn clear(&self) {
    drop(self.subscribers.with(mem::take));
  }
}
