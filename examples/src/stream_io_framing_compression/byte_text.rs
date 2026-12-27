// SPDX-License-Identifier: Apache-2.0

//! Conversions between text and bytes (`ByteString(_)` and `_.utf8String`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::NotUsed};

/// Flows between `String` and [`ByteString`] elements.
pub struct ByteText;

impl ByteText {
  /// Encodes each text as UTF-8.
  #[must_use]
  pub fn encode() -> Flow<String, ByteString, NotUsed> {
    Flow::from_function(|text: String| ByteString::from_string(&text))
  }

  /// Decodes each element as UTF-8. An element must not end inside a character.
  #[must_use]
  pub fn decode() -> Flow<ByteString, String, NotUsed> {
    Flow::from_function(|bytes: ByteString| bytes.decode_string())
  }
}
