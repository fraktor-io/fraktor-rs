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

//! Pure outbound Artery routing and quarantine-gating decision
//! (`Association.scala:122-125,398-508`, `ArteryTransport.scala:1035-1037`).

use super::OutboundMessageKind;

/// Pure routing decision for an outbound Artery message on an `Association`.
#[cfg_attr(test, derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutboundSendDecision {
  /// Message is dropped because the target association is quarantined and the message does not
  /// pierce quarantine (`Association.scala:401,474-480`).
  DropQuarantined,
  /// Message is routed to `(stream_id, queue_index)`.
  Route {
    /// Artery stream identifier (`1` control, `2` ordinary, `3` large).
    stream_id: u8,
    /// Association send-queue index (`0` control, `1` large, `>= 2` ordinary lane).
    queue_index: usize,
  },
}

impl OutboundSendDecision {
  /// Control stream identifier (`ArteryTransport.ControlStreamId`).
  pub const CONTROL_STREAM_ID: u8 = 1;
  /// Ordinary stream identifier (`ArteryTransport.OrdinaryStreamId`).
  pub const ORDINARY_STREAM_ID: u8 = 2;
  /// Large message stream identifier (`ArteryTransport.LargeStreamId`).
  pub const LARGE_STREAM_ID: u8 = 3;
  /// Control send-queue index (`Association.ControlQueueIndex`).
  pub const CONTROL_QUEUE_INDEX: usize = 0;
  /// Large-message send-queue index (`Association.LargeQueueIndex`).
  pub const LARGE_QUEUE_INDEX: usize = 1;
  /// Base ordinary send-queue index (`Association.OrdinaryQueueIndex`).
  pub const ORDINARY_QUEUE_INDEX: usize = 2;

  /// Evaluates quarantine gating and stream/lane selection (`Association.scala:398-508`).
  #[must_use]
  pub const fn evaluate(
    kind: OutboundMessageKind,
    is_quarantined: bool,
    is_priority_destination: bool,
    large_channel_enabled: bool,
    is_large_destination: bool,
    outbound_lanes: usize,
    lane_hash: u64,
  ) -> Self {
    if is_quarantined && !kind.pierces_quarantine() {
      return Self::DropQuarantined;
    }
    match kind {
      | OutboundMessageKind::SystemMessage
      | OutboundMessageKind::ControlMessage
      | OutboundMessageKind::ClearSystemMessageDelivery
      | OutboundMessageKind::DaemonMsgCreate
      | OutboundMessageKind::ActorSelectionPriority => {
        Self::Route { stream_id: Self::CONTROL_STREAM_ID, queue_index: Self::CONTROL_QUEUE_INDEX }
      },
      | OutboundMessageKind::ActorSelectionOrdinary => {
        let lane = Self::select_lane(outbound_lanes, lane_hash);
        Self::Route { stream_id: Self::ORDINARY_STREAM_ID, queue_index: Self::ORDINARY_QUEUE_INDEX + lane }
      },
      | OutboundMessageKind::UserMessage => {
        if is_priority_destination {
          Self::Route { stream_id: Self::CONTROL_STREAM_ID, queue_index: Self::CONTROL_QUEUE_INDEX }
        } else if large_channel_enabled && is_large_destination {
          Self::Route { stream_id: Self::LARGE_STREAM_ID, queue_index: Self::LARGE_QUEUE_INDEX }
        } else {
          let lane = Self::select_lane(outbound_lanes, lane_hash);
          Self::Route { stream_id: Self::ORDINARY_STREAM_ID, queue_index: Self::ORDINARY_QUEUE_INDEX + lane }
        }
      },
    }
  }

  /// Selects an ordinary lane index in `0..outbound_lanes.max(1)`.
  #[must_use]
  pub const fn select_lane(outbound_lanes: usize, lane_hash: u64) -> usize {
    if outbound_lanes <= 1 {
      0
    } else {
      (lane_hash % (outbound_lanes as u64)) as usize
    }
  }
}
