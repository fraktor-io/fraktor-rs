// SPDX-License-Identifier: Apache-2.0

use super::{ActorPathUidGenerator, ActorPathUidInput};
use crate::rng::SplitMix64;

#[test]
fn boundary_corpus_covers_i32_bounds_signs_and_bmp_edges() {
  let corpus = ActorPathUidGenerator::boundary_corpus();
  for required in [
    b"".as_slice(),
    b"+",
    b"-",
    b"0",
    b"+0",
    b"-0",
    b"2147483646",
    b"2147483647",
    b"2147483648",
    b"-2147483647",
    b"-2147483648",
    b"-2147483649",
  ] {
    assert!(corpus.contains(&ActorPathUidInput::from_bytes(required.to_vec())), "missing {required:?}");
  }
  assert!(corpus.iter().any(|item| item.as_str().is_none()), "corpus must include raw invalid UTF-8 bytes");
}

#[test]
fn generator_is_deterministic_for_fixed_seed() {
  let mut rng_a = SplitMix64::new(0x1376_0001);
  let mut rng_b = SplitMix64::new(0x1376_0001);
  assert_eq!(
    ActorPathUidGenerator::generate_batch(&mut rng_a, 64),
    ActorPathUidGenerator::generate_batch(&mut rng_b, 64)
  );
}
