// SPDX-License-Identifier: Apache-2.0

//! Feeds a byte stream to `JsonObjectParser`, the parser of
//! `JsonFraming.objectScanner`. The first byte sets the chunk size, so objects
//! split across chunks at every offset. Like Pekko's `JsonObjectParser`, the
//! maximum length restarts on every `poll`, so an object that spans chunks may
//! exceed it; the target checks only that each object is one whole JSON object.

#![no_main]

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::framing::JsonObjectParser;
use libfuzzer_sys::fuzz_target;

// Below the largest chunk (255 bytes), so one `poll` can reach the
// "exceeded maximumObjectLength" failure.
const MAXIMUM_OBJECT_LENGTH: i32 = 64;
const MAX_INPUT: usize = 256 * 1024;

fuzz_target!(|data: &[u8]| {
  let Some((&chunk_size, stream)) = data.split_first() else {
    return;
  };
  if stream.len() > MAX_INPUT {
    return;
  }
  let mut parser = JsonObjectParser::new(MAXIMUM_OBJECT_LENGTH);
  for chunk in stream.chunks(usize::from(chunk_size).max(1)) {
    parser.offer(&ByteString::from_array(chunk, 0, chunk.len()));
    loop {
      match parser.poll() {
        | Ok(Some(object)) => {
          let bytes = object.to_vec();
          assert_eq!(bytes.first(), Some(&b'{'), "an object starts with its opening brace");
          assert_eq!(bytes.last(), Some(&b'}'), "an object ends with its closing brace");
        },
        | Ok(None) => break,
        | Err(_) => return,
      }
    }
  }
});
