// SPDX-License-Identifier: Apache-2.0

//! How much of a frame payload has arrived.

/// State of the payload that a received frame header announces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgePayloadProgress {
  /// The announced payload exceeds the limit, so the receiver must give the link up.
  TooLarge,
  /// More bytes must arrive before the frame can be taken.
  Incomplete,
  /// The whole payload has arrived.
  Complete,
}
