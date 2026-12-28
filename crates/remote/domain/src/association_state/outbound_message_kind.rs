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

//! Classification of outbound Artery messages for stream routing and quarantine piercing
//! (`Association.scala:332-343,398-508`).

/// Outbound Artery message class determining quarantine piercing and stream selection.
#[cfg_attr(test, derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutboundMessageKind {
  /// Reliable system message (`Watch`, `Unwatch`, `DeathWatchNotification`, etc.).
  SystemMessage,
  /// Side-channel Artery control message (`HandshakeReq`, `HandshakeRsp`, `Quarantined`, `Flush`).
  ControlMessage,
  /// Internal control notice clearing system-message delivery state across quarantine.
  ClearSystemMessageDelivery,
  /// Remote deployment `DaemonMsgCreate`, ordered on the control stream.
  DaemonMsgCreate,
  /// `ActorSelectionMessage` carrying a `PriorityMessage` (e.g. heartbeat).
  ActorSelectionPriority,
  /// `ActorSelectionMessage` carrying an ordinary message.
  ActorSelectionOrdinary,
  /// Regular user message routed by destination policy (priority, large, or ordinary lane).
  UserMessage,
}

impl OutboundMessageKind {
  /// Whether this message class is allowed to pass through a quarantined association
  /// (`Association.scala:332-343,398-404`).
  #[must_use]
  pub const fn pierces_quarantine(self) -> bool {
    matches!(
      self,
      Self::ControlMessage
        | Self::ClearSystemMessageDelivery
        | Self::ActorSelectionPriority
        | Self::ActorSelectionOrdinary
    )
  }
}
