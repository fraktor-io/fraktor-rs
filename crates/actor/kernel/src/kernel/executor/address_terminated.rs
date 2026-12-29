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

//! What a watcher does when a remote node is gone, for [`SharedTables`].

use fraktor_actor_domain::actor::Address;

use super::{cell::RemoteReferences, ActorCell, SharedTables};
use crate::kernel::{
  actor::{actor_ref::ActorRef, death_watch::AddressTerminated},
  dispatch::SystemMessage,
  message::Message,
};

impl SharedTables {
  /// Puts the subscription of `actor` right after `changed` entered or left its tables.
  ///
  /// Mirrors `maintainAddressTerminatedSubscription` (`dungeon/DeathWatch.scala:236-264`,
  /// `ActorRef.scala:1071-1110`). A change of local references alone asks nothing.
  pub(super) fn maintain_address_terminated<'a>(
    &self,
    actor: &ActorRef,
    references: &RemoteReferences,
    changed: impl IntoIterator<Item = &'a ActorRef>,
  ) {
    if changed.into_iter().any(|reference| !reference.is_local()) {
      self.address_terminated_topic.maintain(actor, references);
    }
  }

  /// Handles `AddressTerminated` in the run of `cell` (`dungeon/DeathWatch.scala:218-234`).
  ///
  /// The watchers at `address` are dead, so the cell forgets them. It tells itself the end of
  /// each actor it watches there. Only the end of a child is confirmed, which frees the name of
  /// the child: any other reference may never have resolved to an actor.
  pub(super) fn cell_address_terminated(&self, cell: &mut ActorCell, message: &Message) {
    let Some(notice) = message.downcast_ref::<AddressTerminated>() else {
      return;
    };
    let address = notice.address();
    let self_ref = cell.self_ref();
    let dead = cell.death_watch_mut().remove_watchers_at(address);
    self.maintain_address_terminated(&self_ref, cell.watching().remote_references(), &dead);
    drop(dead);
    for actor in cell.watching().watched_at(address) {
      let existence_confirmed = self_ref.children_hub().is_some_and(|hub| hub.holds(&actor));
      let notification = SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated: true };
      self.send_system_message(&self_ref, notification);
    }
  }

  /// Handles `AddressTerminated` at the function reference `reference`, on the thread of the
  /// publisher (`ActorRef.scala:868-873, 936-956`). One that has stopped has nothing to tell.
  pub(crate) fn function_ref_address_terminated(&self, reference: &ActorRef, message: &Message) {
    let (Some(state), Some(notice)) = (reference.function_ref_state(), message.downcast_ref::<AddressTerminated>())
    else {
      return;
    };
    let (dead, watched) = state.address_terminated(notice.address());
    self.maintain_address_terminated(reference, state.remote_references(), dead.iter().map(|(_, watcher)| watcher));
    drop(dead);
    for actor in watched {
      let notification =
        SystemMessage::DeathWatchNotification { actor, existence_confirmed: false, address_terminated: true };
      self.send_system_message(reference, notification);
    }
  }

  /// Tells every subscriber of the topic that the node at `address` is gone.
  pub(crate) fn publish_address_terminated(&self, address: Address) {
    self.address_terminated_topic.publish(address);
  }
}
