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

//! Where a mailbox keeps its actor.

use alloc::boxed::Box;

/// The state of an actor cell slot guarded by the mailbox gate.
pub(crate) enum CellSlot<C> {
  /// The mailbox is open and no cell is currently parked in the slot.
  Empty,
  /// The mailbox is open and the cell is parked in the slot.
  Present(Box<C>),
  /// The mailbox is closed; no cell may ever be acquired or reinserted.
  Closed,
}
