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

//! What the executor reads and changes on the actor in the slot of its
//! mailbox.

use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::actor_ref::ActorRef;
#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::SupervisorStrategy;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::dispatch::mailbox::Mailbox;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::executor::ActorCell;
use crate::kernel::executor::TerminatedNotice;
use crate::kernel::executor::WatchKey;
use crate::kernel::message::Message;

/// What an actor keeps for one actor it watches: the reference and the
/// message to send in place of `Terminated`.
type WatchingEntry = (ActorRef, Option<Message>);

// What the executor reads and changes on the actor while it is in its slot.
// Each method answers `None` when the actor is out or closed. Values that
// leave the slot are handed back to the caller, which drops them after the
// gate's lock is released.
impl Mailbox<ActorCell> {
  /// Whether the actor in the slot has been created.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_is_created(&self) -> Option<bool> {
    self.gate.with(|gate| gate.cell().map(ActorCell::is_created))
  }

  /// The supervisor strategy of the actor in the slot.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_strategy(&self) -> Option<SupervisorStrategy> {
    self.gate.with(|gate| gate.cell().map(|cell| cell.strategy().clone()))
  }

  /// Attaches `handle` to the actor in the slot, or hands it back when the
  /// actor is out or closed.
  #[cfg(feature = "test-support")]
  pub(crate) fn attach_handle(&self, handle: ActorHandle) -> Option<ActorHandle> {
    self.gate.with(|gate| match gate.cell_mut() {
      | Some(cell) => {
        cell.set_handle(handle);
        None
      },
      | None => Some(handle),
    })
  }

  /// The dispatcher kind of the handle attached to the actor in the slot.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_dispatcher_kind(&self) -> Option<DispatcherKind> {
    self.gate.with(|gate| gate.cell().and_then(ActorCell::handle).and_then(ActorHandle::dispatcher_kind))
  }

  /// Whether `cell`, whose mailbox this is, has failed and holds its instance
  /// for its parent's decision. A failure records its perpetrator, except on
  /// a cell marked failed fatally: a restart whose `post_restart` failed sets
  /// that mark, no later restart clears it, and every later failure keeps it
  /// in place of a perpetrator, as Pekko's `setFailed` keeps `FailedFatally`
  /// (dungeon/FaultHandling.scala:79-82, 215-225). On such a cell only the
  /// suspended mailbox tells the failure.
  #[cfg(feature = "test-support")]
  pub(crate) fn awaits_failure_decision(&self, cell: &ActorCell) -> bool {
    cell.is_created() && (cell.perpetrator().is_some() || (cell.is_failed_fatally() && self.is_suspended()))
  }

  /// Whether the actor in the slot awaits its parent's decision, as
  /// `awaits_failure_decision` tells, and its parent.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_failure_decision(&self) -> Option<(bool, Option<ActorRef>)> {
    self.gate.with(|gate| gate.cell().map(|cell| (self.awaits_failure_decision(cell), cell.parent())))
  }

  /// Gives the actor in the slot what its queue threw, for its first
  /// `Create` to raise, or hands it back when the actor is out or closed.
  pub(crate) fn fail_cell_creation(&self, payload: PanicPayload) -> Option<PanicPayload> {
    self.gate.with(|gate| match gate.cell_mut() {
      | Some(cell) => {
        cell.fail_creation(payload);
        None
      },
      | None => Some(payload),
    })
  }

  /// The entry the actor in the slot keeps for watching `key`.
  pub(crate) fn watching_entry(&self, key: &WatchKey) -> Option<Option<WatchingEntry>> {
    self.gate.with(|gate| gate.cell().map(|cell| cell.death_watch().watching_entry(key).cloned()))
  }

  /// Whether the actor in the slot watches `key`.
  pub(crate) fn is_watching(&self, key: &WatchKey) -> Option<bool> {
    self.gate.with(|gate| gate.cell().map(|cell| cell.death_watch().is_watching(key)))
  }

  /// Records that the actor in the slot watches `target` under `key`.
  pub(crate) fn insert_watching(&self, key: WatchKey, target: &ActorRef) {
    self.gate.with(|gate| {
      if let Some(cell) = gate.cell_mut() {
        cell.death_watch_mut().insert_watching(key, target.clone(), None);
      }
    });
  }

  /// Removes what the actor in the slot keeps for watching `key`: the
  /// entry and the termination notice it has not handled yet.
  pub(crate) fn remove_watching(&self, key: &WatchKey) -> Option<(Option<WatchingEntry>, Option<TerminatedNotice>)> {
    self.gate.with(|gate| {
      gate.cell_mut().map(|cell| {
        let watching = cell.death_watch_mut().remove_watching(key);
        let notice = cell.death_watch_mut().take_terminated(key);
        (watching, notice)
      })
    })
  }

  /// Records `watcher` as watching the actor in the slot under `key`, and
  /// returns the watcher it replaced.
  pub(crate) fn insert_watched_by(&self, key: WatchKey, watcher: &ActorRef) -> Option<Option<ActorRef>> {
    self.gate.with(|gate| gate.cell_mut().map(|cell| cell.death_watch_mut().insert_watched_by(key, watcher.clone())))
  }

  /// Removes the watcher recorded under `key` from the actor in the slot.
  pub(crate) fn remove_watched_by(&self, key: &WatchKey) -> Option<Option<ActorRef>> {
    self.gate.with(|gate| gate.cell_mut().map(|cell| cell.death_watch_mut().remove_watched_by(key)))
  }
}
