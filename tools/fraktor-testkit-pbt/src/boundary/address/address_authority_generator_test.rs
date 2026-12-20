// SPDX-License-Identifier: Apache-2.0

use super::{AddressAuthorityGenerator, AddressAuthorityInput};
use crate::rng::SplitMix64;

#[test]
fn boundary_corpus_covers_all_authority_pairings_and_host_label_edges() {
  let corpus = AddressAuthorityGenerator::boundary_corpus();
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "_", None, None)));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "_", Some("sys".to_owned()), Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "_.", Some("sys".to_owned()), Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "._", Some("sys".to_owned()), Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "a_b.c", Some("sys".to_owned()), Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "a.b_c", Some("sys".to_owned()), Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "a", Some("sys".to_owned()), None)));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "a", None, Some(2552))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "host.example", Some("sys".to_owned()), Some(0))));
  assert!(corpus.contains(&AddressAuthorityInput::new("pekko", "host.example", Some("sys".to_owned()), Some(65535))));
}

#[test]
fn generator_is_deterministic_for_fixed_seed() {
  let mut rng_a = SplitMix64::new(0x1376_0003);
  let mut rng_b = SplitMix64::new(0x1376_0003);
  assert_eq!(
    AddressAuthorityGenerator::generate_batch(&mut rng_a, 64),
    AddressAuthorityGenerator::generate_batch(&mut rng_b, 64)
  );
}
