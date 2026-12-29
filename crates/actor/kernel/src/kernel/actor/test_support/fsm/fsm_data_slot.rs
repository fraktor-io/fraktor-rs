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

//! A single-use slot carrying replacement state data in an
//! [`FsmControl::SetState`](crate::kernel::actor::test_support::fsm::FsmControl::SetState)
//! control message.

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{LockCell, SpinLockFactory};

#[cfg(test)]
#[path = "fsm_data_slot_test.rs"]
mod tests;

/// A single-use slot carrying replacement data for
/// [`FsmControl::SetState`](crate::kernel::actor::test_support::fsm::FsmControl::SetState).
///
/// Messages are read through a shared reference while the state machine needs
/// ownership of the replacement data without requiring `D: Clone` or `D: Sync`.
/// Taking the value leaves the slot empty so a second reading finds nothing
/// and keeps the current data.
pub struct FsmDataSlot<D> {
  slot: LockCell<Option<D>>,
}

impl<D> FsmDataSlot<D> {
  /// Wraps `data` for one `FsmControl::SetState` delivery.
  pub fn new(data: D) -> Self {
    Self { slot: LockCell::new(SpinLockFactory.new_lock(), "FsmControl::SetState::data", Some(data)) }
  }

  /// Takes the stored data out once, returning `None` on subsequent calls.
  pub fn take(&self) -> Option<D> {
    self.slot.with(Option::take)
  }
}
