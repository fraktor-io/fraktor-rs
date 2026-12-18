// SPDX-License-Identifier: Apache-2.0

//! Feeds the same bytes to the `ActorPath` parser and to the `ByteString`
//! decoders (`decode_base64`, `decode_string`). Base64 decodes what it
//! encodes, and a parsed path whose system name and element names survive
//! rendering renders back to an equal path.

#![no_main]

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{actor::actor_path::ActorPath, bytes::byte_string::ByteString};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 64 * 1024;

/// The ASCII characters that URI user info holds without a %-escape (RFC 2396).
const RAW_USER_INFO_SYMBOLS: &str = "!$&'()*+,-.:;=_~";

/// Whether rendering `path` and parsing the rendering gives an equal path.
///
/// As in Pekko v2.0.0, the parser decodes the %-escapes of the system name
/// before a host, and the rendering writes the decoded name raw. A raw `/`,
/// `?`, `#`, `@`, `%`, space or control character then reads differently or
/// not at all (#1069). A `#uid` element with no name renders as its parent.
fn renders_to_an_equal_path(path: &ActorPath) -> bool {
  let address = path.root().address();
  let system_renders_raw = address.host().is_none() || address.system().chars().all(is_raw_user_info);
  let root = path.parent() == *path;
  system_renders_raw && (root || path.elements().iter().all(|name| !name.is_empty()))
}

fn is_raw_user_info(c: char) -> bool {
  if c.is_ascii() {
    c.is_ascii_alphanumeric() || RAW_USER_INFO_SYMBOLS.contains(c)
  } else {
    !c.is_control() && !c.is_whitespace()
  }
}

fn check_rendering(path: &ActorPath) {
  let rendered = path.to_string();
  let reparsed = ActorPath::from_string(&rendered);
  if renders_to_an_equal_path(path) {
    let reparsed = reparsed.unwrap_or_else(|| panic!("{rendered:?} renders a well-formed path that parses"));
    assert_eq!(reparsed, *path, "{rendered:?} parses to the path it was rendered from");
    assert_eq!(reparsed.to_string(), rendered, "{rendered:?} renders the same text again");
  }
}

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  if let Ok(text) = core::str::from_utf8(data) {
    if let Some(path) = ActorPath::from_string(text) {
      check_rendering(&path);
      if let Some(reparsed) = ActorPath::from_string(&path.to_string()) {
        check_rendering(&reparsed);
      }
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
