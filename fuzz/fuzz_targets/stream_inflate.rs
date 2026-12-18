// SPDX-License-Identifier: Apache-2.0

//! Feeds compressed bytes to `InflateDecoderStep`, the parse step of
//! `Compression.gunzip` and `Compression.inflate`, over `MinizInflater`. The
//! first byte picks gzip or deflate. Steps and output are capped, so a
//! decompression bomb ends the run instead of exhausting memory.

#![no_main]

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_adaptor_deflate::MinizInflater;
use fraktor_stream_kernel::kernel::{
  compression::InflateDecoderStep,
  io::{ByteReader, ParseStep},
};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 64 * 1024;
const MAX_BYTES_PER_CHUNK: usize = 1024;
const MAX_STEPS: usize = 1024;

fuzz_target!(|data: &[u8]| {
  let Some((&selector, compressed)) = data.split_first() else {
    return;
  };
  if compressed.len() > MAX_INPUT {
    return;
  }
  let mut step = match selector % 3 {
    | 0 => InflateDecoderStep::gzip(Box::new(MinizInflater::new(true)), MAX_BYTES_PER_CHUNK),
    | 1 => InflateDecoderStep::deflate(Box::new(MinizInflater::new(false)), MAX_BYTES_PER_CHUNK),
    | _ => InflateDecoderStep::deflate(Box::new(MinizInflater::new(true)), MAX_BYTES_PER_CHUNK),
  };
  let mut reader = ByteReader::new(ByteString::from_array(compressed, 0, compressed.len()));
  for _ in 0..MAX_STEPS {
    match step.parse(&mut reader) {
      | Ok(result) => {
        if let Some(chunk) = result.result {
          assert!(chunk.len() <= MAX_BYTES_PER_CHUNK, "a chunk exceeds max_bytes_per_chunk");
        }
        if !reader.has_remaining() && !step.can_work_without_input() {
          break;
        }
      },
      | Err(_) => break,
    }
  }
  step.on_stop();
});
