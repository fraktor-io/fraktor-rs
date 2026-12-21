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

//! What a mailbox keeps under its gate.

use alloc::collections::VecDeque;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::dispatch::{mailbox::CellSlot, SystemMessage};

/// The state guarded by the mailbox's single gate lock: queued system messages
/// and the actor cell slot.
pub(crate) struct MailboxGate<C> {
  pub(crate) system: VecDeque<SystemMessage>,
  pub(crate) cell: CellSlot<C>,
  pub(crate) startup_enqueues: Option<u64>,
}

impl<C> MailboxGate<C> {
  /// The actor in the slot, or `None` when it is out or closed.
  pub(crate) fn cell(&self) -> Option<&C> {
    match &self.cell {
      | CellSlot::Present(cell) => Some(cell),
      | CellSlot::Empty | CellSlot::Closed => None,
    }
  }

  /// The actor in the slot to change, or `None` when it is out or closed.
  pub(crate) fn cell_mut(&mut self) -> Option<&mut C> {
    match &mut self.cell {
      | CellSlot::Present(cell) => Some(cell),
      | CellSlot::Empty | CellSlot::Closed => None,
    }
  }

  pub(crate) fn note_normal_enqueue(&mut self) {
    if let Some(enqueues) = &mut self.startup_enqueues {
      *enqueues = enqueues.wrapping_add(1);
    }
  }

  /// Copies whether system messages wait to `mirror`, which senders read
  /// without the gate. Every change to the system queue ends with it.
  pub(crate) fn mirror_system_queue(&self, mirror: &AtomicBool) {
    mirror.store(!self.system.is_empty(), Ordering::Release);
  }
}
