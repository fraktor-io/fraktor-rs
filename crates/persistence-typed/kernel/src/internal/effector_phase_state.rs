// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Four-phase Pekko `EventSourcedBehavior` state machine (`RequestingRecoveryPermit`,
//! `ReplayingSnapshot`, `ReplayingEvents`, `Running`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne};
use fraktor_actor_typed_kernel::{behavior::Behavior, context::ActorContext};
use fraktor_persistence_typed_domain::effector::EffectorLifecycle;

use crate::internal::SnapshotAfterPersist;

/// Continuation executed once events are persisted (and any triggered snapshot finishes).
pub(crate) type PersistContinuation<E, M> =
  Box<dyn FnOnce(&mut dyn ActorContext<M>, Vec<E>) -> Result<Behavior<M>, ActorError> + Send>;

/// Exact runtime phase of an `EventSourcedEffector` incarnation, matching Apache Pekko v2.0.0
/// (`RequestingRecoveryPermit.scala`, `ReplayingSnapshot.scala`, `ReplayingEvents.scala`,
/// `Running.scala`).
pub(crate) enum EffectorPhaseState<E, M: 'static> {
  /// Phase 1: waiting for `/system/recoveryPermitter` to grant a permit.
  RequestingRecoveryPermit,
  /// Phase 2: waiting for `/system/<snapshotStore>` to reply to `LoadSnapshot`.
  ReplayingSnapshot,
  /// Phase 3: replaying events from `/system/<journal>` in batches.
  ReplayingEvents {
    /// Number of events applied during replay (for post-recovery snapshot check, `#2495`).
    events_replayed: u64,
    /// Whether an event or batch boundary arrived since the last recovery timer tick (`#2674`).
    event_seen_in_interval: bool,
  },
  /// Phase 4a: recovered and handling commands.
  HandlingCommands,
  /// Phase 4b: waiting for `/system/<journal>` to confirm `WriteMessages`.
  PersistingEvents {
    /// Total events expected to be confirmed via `WriteMessageSuccess`.
    expected_events: usize,
    /// Number of `WriteMessageSuccess` responses received so far.
    confirmed_events: usize,
    /// Whether a snapshot follows once all events are confirmed.
    should_snapshot: SnapshotAfterPersist,
    /// Events to hand back to the continuation once persisted.
    in_flight_events: DropOneByOne<Vec<E>>,
    /// Post-persist side-effect callback.
    continuation: DropOneByOne<Option<PersistContinuation<E, M>>>,
  },
  /// Phase 4c: waiting for `/system/<snapshotStore>` to reply to `SaveSnapshot`.
  StoringSnapshot {
    /// Sequence number of the in-flight snapshot save request.
    expected_seq_nr: u64,
    /// Why this snapshot was triggered (`SnapshotWithRetention` vs `SnapshotWithoutRetention`).
    snapshot_reason: SnapshotAfterPersist,
    /// Events for the deferred post-persist continuation (empty for post-recovery snapshots).
    in_flight_events: DropOneByOne<Vec<E>>,
    /// Deferred post-persist callback, or `None` for a post-recovery snapshot.
    continuation: DropOneByOne<Option<PersistContinuation<E, M>>>,
  },
  /// Incarnation has failed or stopped and will not process further commands.
  /// Holds the result of `EffectorLifecycle::ended`, which keeps whether it had entered `Running`.
  Stopped(EffectorLifecycle),
}

impl<E, M: 'static> EffectorPhaseState<E, M> {
  /// Returns the phase without its data. `EffectorLifecycle` holds the rules of the phases.
  pub(crate) const fn lifecycle(&self) -> EffectorLifecycle {
    match self {
      | Self::RequestingRecoveryPermit => EffectorLifecycle::RequestingRecoveryPermit,
      | Self::ReplayingSnapshot => EffectorLifecycle::ReplayingSnapshot,
      | Self::ReplayingEvents { .. } => EffectorLifecycle::ReplayingEvents,
      | Self::HandlingCommands => EffectorLifecycle::HandlingCommands,
      | Self::PersistingEvents { .. } => EffectorLifecycle::PersistingEvents,
      | Self::StoringSnapshot { .. } => EffectorLifecycle::StoringSnapshot,
      | Self::Stopped(ended) => *ended,
    }
  }

  /// Returns the phase of this incarnation after it failed or stopped.
  pub(crate) const fn ended(&self) -> Self {
    Self::Stopped(self.lifecycle().ended())
  }
}
