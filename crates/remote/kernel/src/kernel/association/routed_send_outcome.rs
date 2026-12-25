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

//! Result of routing one outbound message (`Association.scala:398-508`, `Control.scala:235-244`).

use crate::kernel::{
  control_junction::OutboundControlAction, large_message::StreamLaneDecision, system_message::delivery::SendRefusal,
};

/// What became of a message given to [`super::RemoteAssociation::send_routed`].
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a refusal or a control action may hold a message that the caller has to emit or report as dropped"]
pub enum RoutedSendOutcome<M> {
  /// The active peer UID is quarantined and the message does not pierce quarantine, or
  /// [`SystemMessageDelivery`](crate::kernel::system_message::delivery::SystemMessageDelivery)
  /// refused the system message.
  Refused {
    /// Why nothing was queued. The caller publishes a
    /// [`QueueFull`](SendRefusal::QueueFull) message as `Dropped` and sends it to the dead letters, and
    /// only logs a [`Quarantined`](SendRefusal::Quarantined) one (`Association.scala:358-376,407-410,511-516`).
    reason: SendRefusal,
    /// The message that was not queued.
    message: M,
  },
  /// The message waits in the control, an ordinary, or the large queue of the router, or in the reliable
  /// system-message delivery.
  Queued(StreamLaneDecision),
  /// The outbound control junction took the message. The caller must write an
  /// [`Emit`](OutboundControlAction::Emit) downstream now, and must report a
  /// [`Dropped`](OutboundControlAction::Dropped) message.
  Control {
    /// Control stream, queue index, and frame budget.
    decision: StreamLaneDecision,
    /// Action of the junction, holding the message unless it was buffered.
    action: OutboundControlAction<M>,
  },
}
