// SPDX-License-Identifier: Apache-2.0

use super::ActorPathUidInput;
use crate::{corpus::SequenceCodec, shrink::Shrinkable};

#[test]
fn shrink_candidates_are_strictly_smaller_and_canonicalize_digits() {
  let fullwidth_max = ActorPathUidInput::from_text("\u{FF12}\u{FF11}47483647");
  let cands = fullwidth_max.shrink_candidates();
  assert!(cands.contains(&ActorPathUidInput::from_text("2147483647")));
  assert!(cands
    .iter()
    .all(|c| (c.as_bytes().len(), c.as_bytes()) < (fullwidth_max.as_bytes().len(), fullwidth_max.as_bytes())));

  let padded = ActorPathUidInput::from_text("+002147483647");
  let padded_cands = padded.shrink_candidates();
  assert!(padded_cands.contains(&ActorPathUidInput::from_text("002147483647")));
  assert!(padded_cands.contains(&ActorPathUidInput::from_text("+2147483647")));
}

#[test]
fn codec_round_trips_arbitrary_raw_bytes() {
  let raw = ActorPathUidInput::from_bytes(vec![0xFF, 0xE0, 0x9F, 0x80, b'0']);
  assert!(raw.as_str().is_none());
  let encoded = raw.encode_line();
  assert_eq!(ActorPathUidInput::decode_line(&encoded), Ok(raw));
}
