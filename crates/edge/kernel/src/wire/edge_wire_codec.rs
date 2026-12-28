// SPDX-License-Identifier: Apache-2.0

//! Codec for links that keep frame boundaries, and for sending over any link.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::EdgeProfile;
use fraktor_edge_port::{frame::EdgeFrame, EdgeCodecPort, EdgeLinkError};

use super::{EdgeFrameDecoder, FrameHeader};

/// Encoder and decoder of the shared byte format.
///
/// [`EdgeCodecPort::decode`] expects the bytes of exactly one frame, as a WebSocket message carries
/// them. A byte stream such as TCP needs an [`EdgeFrameDecoder`] for receiving.
#[derive(Debug, Clone, Copy)]
pub struct EdgeWireCodec {
  profile: EdgeProfile,
}

impl EdgeWireCodec {
  /// Creates a codec that enforces the frame size of `profile` in both directions.
  #[must_use]
  pub const fn new(profile: EdgeProfile) -> Self {
    Self { profile }
  }
}

impl EdgeCodecPort for EdgeWireCodec {
  /// Appends the encoded frame to `out`, which stays as it was on an error.
  fn encode(&self, frame: &EdgeFrame, out: &mut Vec<u8>) -> Result<(), EdgeLinkError> {
    let payload_len = u16::try_from(frame.payload().len())
      .ok()
      .filter(|len| *len <= self.profile.max_frame_bytes())
      .ok_or(EdgeLinkError::FrameTooLarge)?;
    out.extend_from_slice(&FrameHeader { kind: frame.kind(), seq: frame.seq(), payload_len }.encode());
    out.extend_from_slice(frame.payload());
    Ok(())
  }

  fn decode(&self, bytes: &[u8]) -> Result<EdgeFrame, EdgeLinkError> {
    let mut decoder = EdgeFrameDecoder::new(self.profile);
    decoder.push(bytes);
    match decoder.next_frame()? {
      | Some(frame) if decoder.is_empty() => Ok(frame),
      | _ => Err(EdgeLinkError::MalformedFrame),
    }
  }
}
