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

//! Where values of the user wait in the Classic persistence kernel, and which calls let them go at once.

use serde::{Deserialize, Serialize};

/// Two values wait in each place, down to `Delayed`. The others are calls.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Place {
  /// The handlers of two events, of which the write of the first one is open.
  Handlers,
  /// Two writes of one event each, which wait for the open one.
  Events,
  /// One atomic write of two events, which waits for the open one.
  AtomicEvents,
  /// Two deferred messages, which wait for the open write.
  Deferred,
  /// Two messages that the hook for a failed write defers behind an event. No write follows them.
  LateMessages,
  /// Two commands in the internal stash.
  Commands,
  /// The messages of two deliveries that nobody has confirmed.
  Deliveries,
  /// Two events that the replay filter holds back.
  Filtered,
  /// Two events in the in-memory journal.
  Stored,
  /// The responses to two events, which wait for the responses to an earlier write.
  Delayed,
  /// `persist` before the end of the recovery, with an event and a handler.
  RefusedPersist,
  /// `persist_all` before the end of the recovery, with two events and a handler.
  RefusedPersistAll,
  /// `defer` before the end of the recovery, with a message and a handler.
  RefusedDefer,
  /// The handlers of two events that the journal rejects.
  RejectedWrite,
  /// Two events that an event adapter has written when it fails on the third one.
  FailedWriteAdapter,
  /// Two events that an event adapter has written, and that no serializer knows.
  FailedSerializer,
  /// Two events that one event adapter has read when the next one fails.
  FailedReadAdapter,
  /// Two events that the replay filter discards when it fails the replay.
  FailedFilter,
  /// Two events of an older writer that the replay filter discards.
  RepairedFilter,
  /// The deferred messages of a write request.
  DeferredRequest,
  /// Two events with different persistence ids, which make no atomic write.
  MixedAtomicWrite,
  /// The deliveries that a tick sends again.
  Redeliveries,
  /// The deliveries that a tick warns of.
  TickWarnings,
  /// The deliveries in a warning to the actor.
  WarningMessage,
  /// The deliveries in a snapshot.
  Snapshot,
  /// The deliveries that a snapshot takes the place of (`AtLeastOnceDelivery.scala:371-377`).
  ReplacedDeliveries,
  /// The deliveries before the last one with the same id in a snapshot.
  RepeatedDeliveryId,
  /// A delivery that is confirmed. One panic aborts nothing, but the delivery must not stay counted.
  ConfirmedDelivery,
  /// A delivery whose id a later one gets. A snapshot may hold one above its own number.
  ReusedDeliveryId,
  /// Two events in an in-memory journal that ends.
  EndedStore,
}

impl Place {
  pub(super) const ALL: [Self; 30] = [
    Self::Handlers,
    Self::Events,
    Self::AtomicEvents,
    Self::Deferred,
    Self::LateMessages,
    Self::Commands,
    Self::Deliveries,
    Self::Filtered,
    Self::Stored,
    Self::Delayed,
    Self::RefusedPersist,
    Self::RefusedPersistAll,
    Self::RefusedDefer,
    Self::RejectedWrite,
    Self::FailedWriteAdapter,
    Self::FailedSerializer,
    Self::FailedReadAdapter,
    Self::FailedFilter,
    Self::RepairedFilter,
    Self::DeferredRequest,
    Self::MixedAtomicWrite,
    Self::Redeliveries,
    Self::TickWarnings,
    Self::WarningMessage,
    Self::Snapshot,
    Self::ReplacedDeliveries,
    Self::RepeatedDeliveryId,
    Self::ConfirmedDelivery,
    Self::ReusedDeliveryId,
    Self::EndedStore,
  ];

  /// How many values it lets go.
  pub(super) const fn values(self) -> usize {
    match self {
      | Self::ConfirmedDelivery | Self::ReusedDeliveryId => 1,
      | Self::RefusedPersistAll => 3,
      | _ => 2,
    }
  }
}
