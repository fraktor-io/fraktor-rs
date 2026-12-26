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
use crate::kernel::executor::{ActorCell, RemovedWatch};
use crate::kernel::message::Message;

// What the executor reads and changes on the actor while it is in its slot.
// Each method answers `None` when the actor is out or closed. Values that
// leave the slot are handed back to the caller, which drops them after the
// borrow ends.
impl Mailbox<ActorCell> {
  /// Whether the actor in the slot has been created.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_is_created(&self) -> Option<bool> {
    self.cell.with_cell_mut(|cell| cell.is_created())
  }

  /// The supervisor strategy of the actor in the slot.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_strategy(&self) -> Option<SupervisorStrategy> {
    self.cell.with_cell_mut(|cell| cell.strategy().clone())
  }

  /// Attaches `handle` to the actor in the slot, or hands it back when the
  /// actor is out or closed.
  #[cfg(feature = "test-support")]
  pub(crate) fn attach_handle(&self, handle: ActorHandle) -> Option<ActorHandle> {
    let mut handle = Some(handle);
    self.cell.with_cell_mut(|cell| {
      if let Some(attached) = handle.take() {
        cell.set_handle(attached);
      }
    });
    handle
  }

  /// The dispatcher kind of the handle attached to the actor in the slot.
  #[cfg(feature = "test-support")]
  pub(crate) fn cell_dispatcher_kind(&self) -> Option<DispatcherKind> {
    self.cell.with_cell_mut(|cell| cell.handle().and_then(ActorHandle::dispatcher_kind))?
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
    self.cell.with_cell_mut(|cell| (self.awaits_failure_decision(cell), cell.parent()))
  }

  /// Registers a plain watch of `watchee` on the actor in the slot
  /// (`DeathWatch::register_plain_watch`). A run that starts meanwhile waits for the
  /// end of the borrow.
  pub(crate) fn register_watch_in_slot(&self, watchee: &ActorRef) -> Option<Result<bool, Message>> {
    self.cell.with_cell_mut(|cell| cell.death_watch_mut().register_plain_watch(watchee))
  }

  /// Takes the watch of `watchee` and its queued notice from the actor in the slot.
  pub(crate) fn remove_watch_in_slot(&self, watchee: &ActorRef) -> Option<RemovedWatch> {
    let key = watchee.watch_key();
    self.cell.with_cell_mut(|cell| {
      let death_watch = cell.death_watch_mut();
      (death_watch.remove_watching(&key), death_watch.take_terminated(&key))
    })
  }

  /// Gives the actor in the slot what its queue threw, for its first
  /// `Create` to raise, or hands it back when the actor is out or closed.
  pub(crate) fn fail_cell_creation(&self, payload: PanicPayload) -> Option<PanicPayload> {
    let mut payload = Some(payload);
    self.cell.with_cell_mut(|cell| {
      if let Some(thrown) = payload.take() {
        cell.fail_creation(thrown);
      }
    });
    payload
  }
}
