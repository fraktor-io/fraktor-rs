// SPDX-License-Identifier: Apache-2.0

use super::{ActorSystemNameGenerator, ActorSystemNameInput};
use crate::rng::SplitMix64;

#[test]
fn boundary_corpus_covers_empty_leading_trailing_and_ascii_neighbors() {
  let corpus = ActorSystemNameGenerator::boundary_corpus();
  for required in ["", "a", "z", "A", "Z", "0", "9", "-", "_", "-a", "_a", "a-", "a_", "/", ":", "@", "[", "`", "{"] {
    assert!(corpus.contains(&ActorSystemNameInput::new(required)), "missing {required:?}");
  }
  assert!(corpus.iter().any(|item| !item.as_str().is_ascii()), "corpus must include non-ASCII Unicode cases");
}

#[test]
fn generator_is_deterministic_for_fixed_seed() {
  let mut rng_a = SplitMix64::new(0x1376_0002);
  let mut rng_b = SplitMix64::new(0x1376_0002);
  assert_eq!(
    ActorSystemNameGenerator::generate_batch(&mut rng_a, 64),
    ActorSystemNameGenerator::generate_batch(&mut rng_b, 64)
  );
}
