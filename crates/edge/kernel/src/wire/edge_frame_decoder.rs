// SPDX-License-Identifier: Apache-2.0

//! Reassembly of frames from a stream of bytes.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::{
  wire::{EdgeFrameLimit, EdgePayloadProgress},
  EdgeProfile,
};
use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError};

use super::FrameHeader;

/// Splits the bytes received over one link into frames.
///
/// A new link needs a new decoder, because the bytes of a cut-off frame must not run into the next
/// link. The host takes all complete frames after each [`Self::push`], so the decoder holds at most
/// one incomplete frame between pushes.
#[derive(Debug, Clone)]
pub struct EdgeFrameDecoder {
  limit: EdgeFrameLimit,
  buffer: Vec<u8>,
}

impl EdgeFrameDecoder {
  /// Creates a decoder without buffered bytes that accepts the frame size of `profile`.
  #[must_use]
  pub const fn new(profile: EdgeProfile) -> Self {
    Self { limit: EdgeFrameLimit::new(profile.max_frame_bytes()), buffer: Vec::new() }
  }

  /// Appends received `bytes`, which may hold a part of a frame or several frames.
  pub fn push(&mut self, bytes: &[u8]) {
    self.buffer.extend_from_slice(bytes);
  }

  /// Takes the next complete frame, or returns `None` when more bytes must arrive first.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] for an unknown frame kind and
  /// [`EdgeLinkError::FrameTooLarge`] for a payload over the limit. The frame boundaries are lost
  /// then, so every later call returns the same error and the host must close the link.
  pub fn next_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    let Some((bytes, rest)) = self.buffer.split_first_chunk::<{ FrameHeader::BYTES }>() else {
      return Ok(None);
    };
    let header = FrameHeader::decode(*bytes)?;
    match self.limit.progress(header.payload_len, rest.len()) {
      | EdgePayloadProgress::TooLarge => Err(EdgeLinkError::FrameTooLarge),
      | EdgePayloadProgress::Incomplete => Ok(None),
      | EdgePayloadProgress::Complete => {
        let end = FrameHeader::BYTES + usize::from(header.payload_len);
        let payload = self.buffer.drain(..end).skip(FrameHeader::BYTES).collect();
        Ok(Some(EdgeFrame::new(header.seq, header.kind, payload)))
      },
    }
  }

  /// Tells whether every byte pushed so far has been part of a returned frame.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.buffer.is_empty()
  }
}
