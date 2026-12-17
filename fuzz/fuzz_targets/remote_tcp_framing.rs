// SPDX-License-Identifier: Apache-2.0

//! Feeds one inbound Artery TCP connection to `TcpFramingDecoder`: the magic,
//! the stream id, and length-prefixed frames. The first byte sets the chunk
//! size, so frames split across chunks at every offset.

#![no_main]

use fraktor_actor as _;
use fraktor_remote_kernel::kernel::framing::{ChunkOutcome, FramingError, FramingPhase, TcpFramingDecoder};
use fraktor_remote_kernel_domain::framing::{FrameLimits, TcpMagic};
use libfuzzer_sys::fuzz_target;

// Small limits keep the frame buffers small; the decoder must reject longer frames.
const MAXIMUM_FRAME_SIZE: u32 = 4 * 1024;
const MAXIMUM_LARGE_FRAME_SIZE: u32 = 16 * 1024;
const MAX_INPUT: usize = 256 * 1024;

fuzz_target!(|data: &[u8]| {
  let Some((&chunk_size, connection)) = data.split_first() else {
    return;
  };
  if connection.len() > MAX_INPUT {
    return;
  }
  let limits = FrameLimits::new(MAXIMUM_FRAME_SIZE, MAXIMUM_LARGE_FRAME_SIZE);
  let mut decoder = TcpFramingDecoder::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], limits);
  for chunk in connection.chunks(usize::from(chunk_size).max(1)) {
    if offer(&mut decoder, chunk).is_err() {
      return;
    }
  }
  // Input that ends between frames completes the connection; anything else fails it.
  if decoder.end_of_input().is_ok() && drain(&mut decoder).is_ok() {
    assert_eq!(decoder.phase(), FramingPhase::Closed, "the connection ends closed");
  }
});

fn offer(decoder: &mut TcpFramingDecoder, chunk: &[u8]) -> Result<(), FramingError> {
  // A deferred chunk waits until downstream releases the frames ahead of it.
  while decoder.offer(chunk)? == ChunkOutcome::Deferred {
    drain(decoder)?;
  }
  drain(decoder)
}

fn drain(decoder: &mut TcpFramingDecoder) -> Result<(), FramingError> {
  loop {
    let frame_len = decoder.poll_frame()?.map(|frame| frame.bytes.len());
    match frame_len {
      | Some(len) => assert!(len <= MAXIMUM_LARGE_FRAME_SIZE as usize, "a frame exceeds its limit"),
      | None if decoder.phase() == FramingPhase::Emitting => {},
      | None => return Ok(()),
    }
    decoder.consume_frame()?;
  }
}
