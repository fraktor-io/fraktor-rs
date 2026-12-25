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

//! Events delivered to [`PersistentActorBehavior::receive_recover`](super::PersistentActorBehavior::receive_recover).

use fraktor_actor_kernel::kernel::sync::Arc;

use crate::{adapter::PersistentRepr, snapshot::protocol::SelectedSnapshot};

/// One step of classic persistent actor recovery (`Eventsourced.scala:654-663`).
#[derive(Clone)]
pub enum RecoveryEvent {
  /// Snapshot loaded before journal replay begins.
  SnapshotOffer(SelectedSnapshot),
  /// One replayed event from the journal.
  Event(Arc<PersistentRepr>),
  /// Signals that snapshot loading and event replay have finished.
  RecoveryCompleted,
}
