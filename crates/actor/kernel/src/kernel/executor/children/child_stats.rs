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

//! Entry stored under one child name in a parent's container.

use super::ChildRecord;
use crate::kernel::actor::actor_ref::ActorRef;

/// What a parent holds under one child name.
///
/// Mirrors Pekko's `ChildStats` (`FaultHandling.scala:40-47`): either a
/// reservation (`ChildNameReserved`) before the child is visible to look-ups,
/// or a visible child (`ChildRestartStats`).
pub(in super::super) enum ChildStats {
  /// Reserved name before the actor is built (`None`), or an installed actor
  /// waiting for `Supervise` or inherited suspends before `initChild` makes
  /// it visible (`Some`).
  Reserved(Option<ChildRecord>),
  /// Visible child registered in the parent's container.
  Child(ChildRecord),
}

impl ChildStats {
  /// Returns whether the slot is an unclaimed reservation (`Reserved(None)`).
  pub(super) fn is_unclaimed(&self) -> bool {
    matches!(self, Self::Reserved(None))
  }

  /// Returns the handle visible to `child()`, `children()`, and `getSingleChild`.
  pub(super) fn visible_child(&self) -> Option<&ActorRef> {
    match self {
      | Self::Child(record) => Some(&record.child),
      | Self::Reserved(_) => None,
    }
  }

  /// Returns the supervision record of an installed child, whether visible or
  /// still waiting inside its reservation.
  pub(super) fn record(&self) -> Option<&ChildRecord> {
    match self {
      | Self::Child(record) => Some(record),
      | Self::Reserved(record) => record.as_ref(),
    }
  }

  /// Returns a mutable reference to the supervision record of an installed child.
  pub(super) fn record_mut(&mut self) -> Option<&mut ChildRecord> {
    match self {
      | Self::Child(record) => Some(record),
      | Self::Reserved(record) => record.as_mut(),
    }
  }

  /// Consumes this slot and returns its supervision record, if installed.
  pub(super) fn into_record(self) -> Option<ChildRecord> {
    match self {
      | Self::Child(record) => Some(record),
      | Self::Reserved(record) => record,
    }
  }
}
