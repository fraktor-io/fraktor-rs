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

//! What the phase of a TLS session lets the inbound side do (`TlsGraphStage.scala:178-237`,
//! `301-307`, `330-331`, `350-358`, `io_tls_impl.qnt` `Phase`).

use super::TlsTransportInput;

/// Phase of the TLS session (`TlsGraphStage.scala:178-237`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsPhase {
  /// Both sides are open.
  Bidirectional,
  /// The engine still has bytes for the peer, and nothing else goes on.
  FlushingOutbound,
  /// The `close_notify` of the stage is sent, and that of the peer is still to come.
  AwaitingClose,
  /// The plaintext input has completed.
  OutboundClosed,
  /// The plaintext output has cancelled.
  InboundClosed,
  /// The transport output has cancelled.
  TransportOutputCancelled,
  /// The session is over.
  Completed,
}

impl TlsPhase {
  /// Whether the next turn with demand of the transport flushes the outbound side; `close_owed`
  /// says whether the engine still has to wrap its `close_notify`.
  #[must_use]
  pub const fn owes_flush(self, close_owed: bool) -> bool {
    match self {
      | Self::FlushingOutbound => true,
      | Self::OutboundClosed => close_owed,
      | Self::Bidirectional
      | Self::AwaitingClose
      | Self::InboundClosed
      | Self::TransportOutputCancelled
      | Self::Completed => false,
    }
  }

  /// Whether the stage reads records of the transport input (`inboundReady`, `awaitingCloseReady`).
  ///
  /// The wait for the peer discards plaintext, so it needs no demand. `plaintext_taken` says
  /// whether the plaintext output has demand or is closed.
  #[must_use]
  pub const fn reads_records(self, close_owed: bool, transport_demand: bool, plaintext_taken: bool) -> bool {
    match self {
      | Self::FlushingOutbound => false,
      | Self::AwaitingClose => true,
      | Self::OutboundClosed => plaintext_taken && (transport_demand || !close_owed),
      | Self::Bidirectional | Self::InboundClosed | Self::TransportOutputCancelled | Self::Completed => plaintext_taken,
    }
  }

  /// Whether the end of the transport input closes the inbound side now, which reports a truncation
  /// (`doInbound`); a drain of accepted plaintext goes first (`drainBeforeInboundClose`).
  #[must_use]
  pub const fn ends_inbound(self, input: TlsTransportInput, drains_accepted: bool) -> bool {
    match self {
      | Self::Bidirectional | Self::OutboundClosed => input.is_depleted(),
      | Self::InboundClosed => input.is_depleted() && !drains_accepted,
      | Self::FlushingOutbound | Self::AwaitingClose | Self::TransportOutputCancelled | Self::Completed => false,
    }
  }
}
