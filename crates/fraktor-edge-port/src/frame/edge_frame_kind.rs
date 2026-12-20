// SPDX-License-Identifier: Apache-2.0

//! Discriminant for frames exchanged over an edge link.

/// Wire frame kind exchanged between an edge client bridge and a gateway proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeFrameKind {
  /// Session handshake initiated by the edge client.
  Handshake,
  /// Handshake acknowledgement returned by the gateway with initial credits.
  HandshakeAck,
  /// Handshake rejection returned by the gateway when a session request is denied.
  HandshakeReject,
  /// Application data payload frame subject to credit flow control.
  Data,
  /// Credit replenishment grant from receiver to sender.
  CreditGrant,
  /// Liveness probe frame.
  Ping,
  /// Response to a [`Self::Ping`] frame.
  Pong,
}
