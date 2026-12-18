// SPDX-License-Identifier: Apache-2.0

//! Feeds the same bytes to the `ActorPath` parser and to the `ByteString`
//! decoders (`decode_base64`, `decode_string`). Base64 decodes what it
//! encodes, and a parsed path renders back to a parsable path.

#![no_main]

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{actor::actor_path::ActorPath, bytes::byte_string::ByteString};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 64 * 1024;

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  if let Ok(text) = core::str::from_utf8(data) {
    if let Some(path) = ActorPath::from_string(text) {
      assert!(ActorPath::from_string(&path.to_string()).is_some(), "a parsed path renders to a parsable path");
    }
  }
  let bytes = ByteString::from_array(data, 0, data.len());
  let decoded = bytes.decode_string();
  assert!(decoded.len() <= data.len() * 3, "U+FFFD replaces at most one byte with three");
  if let Some(raw) = bytes.decode_base64() {
    assert!(raw.len() <= data.len(), "Base64 decodes to fewer bytes than it reads");
  }
  let round_trip = bytes.encode_base64().decode_base64().map(|raw| raw.to_vec());
  assert_eq!(round_trip.as_deref(), Some(data), "Base64 decodes what it encodes");
});
