// SPDX-License-Identifier: Apache-2.0

use super::AddressAuthorityInput;
use crate::{corpus::SequenceCodec, shrink::Shrinkable};

#[test]
fn shrink_candidates_simplify_each_authority_component() {
  let input = AddressAuthorityInput::new("pekko", "my_host", Some("sys".to_owned()), Some(2552));
  let cands = input.shrink_candidates();
  assert!(cands.contains(&AddressAuthorityInput::new("", "my_host", Some("sys".to_owned()), Some(2552))));
  assert!(cands.contains(&AddressAuthorityInput::new("pekko", "", Some("sys".to_owned()), Some(2552))));
  assert!(cands.contains(&AddressAuthorityInput::new("pekko", "my_host", None, Some(2552))));
  assert!(cands.contains(&AddressAuthorityInput::new("pekko", "my_host", Some("sys".to_owned()), Some(0))));
}

#[test]
fn codec_round_trips_local_and_remote_authority_inputs() {
  for input in [
    AddressAuthorityInput::new("pekko", "local_sys", None, None),
    AddressAuthorityInput::new("", "a_b.c\n", Some("sys 1".to_owned()), Some(65535)),
    AddressAuthorityInput::new("akka", "host", Some(String::new()), None),
  ] {
    let encoded = input.encode_line();
    assert_eq!(AddressAuthorityInput::decode_line(&encoded), Ok(input));
  }
}
