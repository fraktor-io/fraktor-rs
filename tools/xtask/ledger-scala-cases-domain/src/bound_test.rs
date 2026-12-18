// SPDX-License-Identifier: Apache-2.0
use super::{within_bound, StepsPerCharacter};

#[test]
fn the_bound_allows_exactly_its_steps_and_no_more() {
  for (k, chars) in [(1, 0), (1, 5), (8, 0), (8, 217), (3, 1000)] {
    let last = k * chars + (k - 1);
    assert!(within_bound(last, chars, k), "{last} steps, {chars} characters, bound {k}");
    assert!(!within_bound(last + 1, chars, k), "{} steps, {chars} characters, bound {k}", last + 1);
  }
}

#[test]
fn a_bound_is_positive() {
  assert_eq!(StepsPerCharacter::new(0), None);
  assert_eq!(StepsPerCharacter::new(1).map(StepsPerCharacter::get), Some(1));
  assert_eq!(StepsPerCharacter::LEDGER.get(), 8);
}
