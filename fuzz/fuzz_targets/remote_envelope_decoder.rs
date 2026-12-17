// SPDX-License-Identifier: Apache-2.0

//! Feeds one Artery envelope buffer to `EnvelopeDecoder` and, when it decodes,
//! reads the handshake control message of `ControlCodec` from it.

#![no_main]

use fraktor_actor as _;
use fraktor_remote_kernel::kernel::{control::ControlCodec, envelope::EnvelopeDecoder};
use libfuzzer_sys::fuzz_target;

// An envelope larger than the default large-frame limit never reaches the decoder.
const MAX_INPUT: usize = 2 * 1024 * 1024;

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  let mut decoder = EnvelopeDecoder::new();
  assert!(decoder.acquire(data.to_vec()).is_ok(), "an idle decoder takes the buffer");
  if let Ok(envelope) = decoder.decode() {
    assert!(envelope.payload_offset() <= data.len(), "the payload starts inside the buffer");
    assert_eq!(envelope.buffer(), data, "the decoder keeps the buffer it was given");
    if ControlCodec::decode(envelope).is_err() {
      return;
    }
  }
});
