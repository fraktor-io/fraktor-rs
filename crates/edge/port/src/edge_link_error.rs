// SPDX-License-Identifier: Apache-2.0

//! Error type returned by edge link and codec port operations.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

/// Failure reported by an [`crate::EdgeLinkPort`] or [`crate::EdgeCodecPort`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeLinkError {
  /// Transport link is closed or not active.
  Closed,
  /// Frame payload exceeds the configured maximum frame size.
  FrameTooLarge,
  /// Frame could not be decoded or is invalid for the current session state.
  MalformedFrame,
  /// Frame repeats, or is older than, a frame already accepted over this link.
  DuplicateFrame,
  /// Outbound send rejected because no flow-control credits are available.
  Backpressure,
  /// Underlying transport I/O operation failed.
  IoFailure,
}

impl Display for EdgeLinkError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let message = match self {
      | Self::Closed => "edge link is closed",
      | Self::FrameTooLarge => "edge frame exceeds maximum frame size",
      | Self::MalformedFrame => "edge frame is malformed or unexpected",
      | Self::DuplicateFrame => "edge frame was already received",
      | Self::Backpressure => "edge credit budget exhausted",
      | Self::IoFailure => "edge link transport I/O failure",
    };
    f.write_str(message)
  }
}

impl Error for EdgeLinkError {}
