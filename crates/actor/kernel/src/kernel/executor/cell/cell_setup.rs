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

//! What the mailbox built for an actor tells its cell.

use alloc::string::String;

use crate::kernel::actor::dispatch_settings::CapacityLimit;

/// What the mailbox built for an actor tells its cell.
pub(crate) struct CellSetup {
  /// The capacities of the mailbox and of the stash.
  pub(crate) capacities: (CapacityLimit, CapacityLimit),
  /// What the actor requires and got instead, when the shared queue of its
  /// dispatcher does not fulfill its requirement.
  pub(crate) wrong_queue: Option<String>,
}
