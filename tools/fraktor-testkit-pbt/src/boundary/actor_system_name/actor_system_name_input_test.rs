// SPDX-License-Identifier: Apache-2.0

use super::ActorSystemNameInput;
use crate::{corpus::SequenceCodec, shrink::Shrinkable};

#[test]
fn shrink_candidates_strictly_reduce_length_or_bytes() {
  let input = ActorSystemNameInput::new("z-foo_9");
  let cands = input.shrink_candidates();
  assert!(cands.contains(&ActorSystemNameInput::new("")));
  assert!(cands.contains(&ActorSystemNameInput::new("a-foo_9")));
  assert!(cands
    .iter()
    .all(|c| (c.as_str().len(), c.as_str().as_bytes()) < (input.as_str().len(), input.as_str().as_bytes())));
}

#[test]
fn codec_round_trips_control_and_unicode_names() {
  let input = ActorSystemNameInput::new("sys\n\r\0é");
  let encoded = input.encode_line();
  assert_eq!(ActorSystemNameInput::decode_line(&encoded), Ok(input));
}
