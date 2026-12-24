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

#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_ref::ActorRef;
#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::SupervisorStrategy;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::dispatch::mailbox::Mailbox;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::executor::ActorCell;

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

  /// Records that the actor in the slot could not be started, so that no later
  /// run creates it. An actor that is there already stays as it is.
  pub(crate) fn fail_start(&self) {
    self.gate.with(|gate| {
      if let Some(cell) = gate.cell_mut().filter(|cell| !cell.is_created()) {
        cell.record_start_failure();
      }
    });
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
}
