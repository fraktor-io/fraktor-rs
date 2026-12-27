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

//! Drop guard ensuring an unstarted [`ActorGraphInterpreter`] tears down its shells even when
//! its parent [`StreamSupervisor`](super::StreamSupervisor) stops before processing `Supervise`.

use alloc::boxed::Box;

use crate::kernel::{fusing::ActorGraphInterpreter, sync::LockCell};

#[cfg(test)]
#[path = "unstarted_interpreter_slot_test.rs"]
mod tests;

/// Owns an [`ActorGraphInterpreter`] until the child actor's [`Props`] factory claims it.
///
/// If spawning fails or the parent terminates before `Supervise` runs (`abort_unstarted_child`),
/// dropping this slot takes the unstarted interpreter out of the lock and calls
/// [`ActorGraphInterpreter::tear_down`] outside the lock so every shell receives
/// `AbruptTerminationError` without risking lock re-entrancy.
pub(crate) struct UnstartedInterpreterSlot {
  /// Boxed, because the props of the running actor keep the empty slot.
  slot: LockCell<Option<Box<ActorGraphInterpreter>>>,
}

impl UnstartedInterpreterSlot {
  /// Wraps `actor` until the child factory takes ownership.
  pub(crate) fn new(actor: ActorGraphInterpreter) -> Self {
    Self { slot: LockCell::new(Some(Box::new(actor))) }
  }

  /// Claims the wrapped [`ActorGraphInterpreter`] once; subsequent calls return `None`.
  pub(crate) fn take(&self) -> Option<ActorGraphInterpreter> {
    self.slot.with(Option::take).map(|actor| *actor)
  }
}

impl Drop for UnstartedInterpreterSlot {
  fn drop(&mut self) {
    let unstarted = self.slot.with(Option::take);
    if let Some(mut unstarted) = unstarted {
      unstarted.tear_down();
    }
  }
}
