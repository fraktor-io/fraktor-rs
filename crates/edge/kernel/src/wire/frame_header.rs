// SPDX-License-Identifier: Apache-2.0

//! Fixed-size header in front of every frame payload.

use fraktor_edge_port::{frame::EdgeFrameKind, EdgeLinkError};

/// Decoded header of one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FrameHeader {
  pub(super) kind: EdgeFrameKind,
  pub(super) seq: u32,
  pub(super) payload_len: u16,
}

impl FrameHeader {
  pub(super) const BYTES: usize = 7;

  pub(super) const fn encode(self) -> [u8; Self::BYTES] {
    let [s0, s1, s2, s3] = self.seq.to_be_bytes();
    let [l0, l1] = self.payload_len.to_be_bytes();
    [Self::tag(self.kind), s0, s1, s2, s3, l0, l1]
  }

  pub(super) const fn decode(bytes: [u8; Self::BYTES]) -> Result<Self, EdgeLinkError> {
    let [tag, s0, s1, s2, s3, l0, l1] = bytes;
    match Self::kind(tag) {
      | Some(kind) => {
        Ok(Self { kind, seq: u32::from_be_bytes([s0, s1, s2, s3]), payload_len: u16::from_be_bytes([l0, l1]) })
      },
      | None => Err(EdgeLinkError::MalformedFrame),
    }
  }

  const fn tag(kind: EdgeFrameKind) -> u8 {
    match kind {
      | EdgeFrameKind::Handshake => 1,
      | EdgeFrameKind::HandshakeAck => 2,
      | EdgeFrameKind::HandshakeReject => 3,
      | EdgeFrameKind::Data => 4,
      | EdgeFrameKind::CreditGrant => 5,
      | EdgeFrameKind::Ping => 6,
      | EdgeFrameKind::Pong => 7,
    }
  }

  const fn kind(tag: u8) -> Option<EdgeFrameKind> {
    match tag {
      | 1 => Some(EdgeFrameKind::Handshake),
      | 2 => Some(EdgeFrameKind::HandshakeAck),
      | 3 => Some(EdgeFrameKind::HandshakeReject),
      | 4 => Some(EdgeFrameKind::Data),
      | 5 => Some(EdgeFrameKind::CreditGrant),
      | 6 => Some(EdgeFrameKind::Ping),
      | 7 => Some(EdgeFrameKind::Pong),
      | _ => None,
    }
  }
}
