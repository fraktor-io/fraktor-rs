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

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{behavior::Behavior, context::ActorContext};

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
    in_flight_events: Vec<E>,
    /// Post-persist side-effect callback.
    continuation: Option<PersistContinuation<E, M>>,
  },
  /// Phase 4c: waiting for `/system/<snapshotStore>` to reply to `SaveSnapshot`.
  StoringSnapshot {
    /// Sequence number of the in-flight snapshot save request.
    expected_seq_nr: u64,
    /// Why this snapshot was triggered (`SnapshotWithRetention` vs `SnapshotWithoutRetention`).
    snapshot_reason: SnapshotAfterPersist,
    /// Events for the deferred post-persist continuation (empty for post-recovery snapshots).
    in_flight_events: Vec<E>,
    /// Deferred post-persist callback, or `None` for a post-recovery snapshot.
    continuation: Option<PersistContinuation<E, M>>,
  },
  /// Incarnation has failed or stopped and will not process further commands.
  Stopped {
    /// Whether the incarnation had entered Phase 4 (`Running`) before it ended.
    reached_running: bool,
  },
}

impl<E, M: 'static> EffectorPhaseState<E, M> {
  /// Returns whether incoming commands must be stashed (or rejected as unhandled if stopping).
  pub(crate) const fn is_busy(&self) -> bool {
    matches!(
      self,
      Self::RequestingRecoveryPermit
        | Self::ReplayingSnapshot
        | Self::ReplayingEvents { .. }
        | Self::PersistingEvents { .. }
        | Self::StoringSnapshot { .. }
    )
  }

  /// Returns whether this incarnation is still in one of the three recovery phases.
  pub(crate) const fn is_recovering(&self) -> bool {
    matches!(self, Self::RequestingRecoveryPermit | Self::ReplayingSnapshot | Self::ReplayingEvents { .. })
  }

  /// Returns whether this incarnation is in Phase 4 (`Running`).
  pub(crate) const fn is_running(&self) -> bool {
    matches!(self, Self::HandlingCommands | Self::PersistingEvents { .. } | Self::StoringSnapshot { .. })
  }

  /// Returns whether this incarnation is in Phase 4 (`Running`) or had entered it before it ended.
  pub(crate) const fn has_reached_running(&self) -> bool {
    self.is_running() || matches!(self, Self::Stopped { reached_running: true })
  }
}
