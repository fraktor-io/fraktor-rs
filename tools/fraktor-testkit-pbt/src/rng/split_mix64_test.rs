// SPDX-License-Identifier: Apache-2.0

use super::SplitMix64;

#[test]
fn fixed_seed_produces_repeatable_sequence() {
  let mut first = SplitMix64::new(0x1234_5678_9ABC_DEF0);
  let mut second = SplitMix64::new(0x1234_5678_9ABC_DEF0);
  assert_eq!(first.state(), second.state());
  for _ in 0..128 {
    assert_eq!(first.next_u64(), second.next_u64());
  }
  assert_eq!(first.state(), second.state());
}

#[test]
fn range_and_bounds_stay_within_limits() {
  let mut rng = SplitMix64::new(0xCAFE_BABE);
  for _ in 0..512 {
    assert!(rng.next_u64_below(7) < 7);
    assert!(rng.next_usize(13) < 13);
    let u = rng.next_range_u64(10, 20);
    assert!((10..=20).contains(&u));
    let i = rng.next_range_i64(-5, 5);
    assert!((-5..=5).contains(&i));
  }
  assert_eq!(rng.next_range_u64(42, 42), 42);
  assert_eq!(rng.next_range_i64(-9, -9), -9);
  assert!(rng.chance_percent(100));
  assert!(!rng.chance_percent(0));
  let _full_u64 = rng.next_range_u64(0, u64::MAX);
  let _full_i64 = rng.next_range_i64(i64::MIN, i64::MAX);
  let _u32_val = rng.next_u32();
  let _bool_val = rng.next_bool();
}

#[test]
fn choose_bytes_and_split_are_deterministic() {
  let mut first = SplitMix64::new(77);
  let mut second = SplitMix64::new(77);
  assert_eq!(first.choose::<u8>(&[]), None);
  let items = [10, 20, 30, 40];
  assert_eq!(first.choose(&items), second.choose(&items));
  assert_eq!(first.next_bytes(16), second.next_bytes(16));
  let mut child_a = first.split();
  let mut child_b = second.split();
  assert_eq!(child_a.next_u64(), child_b.next_u64());
}

#[test]
#[should_panic(expected = "upper_exclusive must be non-zero")]
fn next_u64_below_panics_on_zero() {
  let mut rng = SplitMix64::new(1);
  let _ = rng.next_u64_below(0);
}

#[test]
#[should_panic(expected = "upper_exclusive must be non-zero")]
fn next_usize_panics_on_zero() {
  let mut rng = SplitMix64::new(1);
  let _ = rng.next_usize(0);
}
