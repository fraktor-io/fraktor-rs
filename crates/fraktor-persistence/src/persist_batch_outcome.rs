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

//! Result payload returned by bundle event-persistence helpers.

use fraktor_persistence_kernel::lifecycle::{PersistenceCommand, PersistenceOutcome};

/// Lifecycle outcomes and follow-up commands emitted after persisting a batch of events.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistBatchOutcome<M> {
  /// Outcomes delivered by [`fraktor_persistence_kernel::lifecycle::PersistentActor::on_write_result`].
  pub outcomes: Vec<PersistenceOutcome<M>>,
  /// Follow-up commands (such as [`PersistenceCommand::ScheduleBackoff`] or
  /// [`PersistenceCommand::StopActor`]) that callers must honor.
  pub commands: Vec<PersistenceCommand>,
}
