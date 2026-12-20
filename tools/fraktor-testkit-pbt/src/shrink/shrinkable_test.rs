// SPDX-License-Identifier: Apache-2.0

use super::Shrinkable;

#[test]
fn unsigned_integers_shrink_strictly_toward_zero() {
  assert!(0_u8.shrink_candidates().is_empty());
  assert_eq!(1_u8.shrink_candidates(), vec![0]);
  assert_eq!(10_u64.shrink_candidates(), vec![0, 5, 8, 9]);
  assert!(10_u16.shrink_candidates().iter().all(|&v| v < 10));
  assert!(10_u32.shrink_candidates().iter().all(|&v| v < 10));
  assert!(10_usize.shrink_candidates().iter().all(|&v| v < 10));
}

#[test]
fn signed_integers_shrink_toward_zero_including_min() {
  assert!(0_i64.shrink_candidates().is_empty());
  let neg = (-10_i64).shrink_candidates();
  assert_eq!(neg[0], 0);
  assert!(neg.contains(&10));
  assert!(neg.contains(&-9));
  let min_cands = i64::MIN.shrink_candidates();
  assert!(min_cands.contains(&0));
  assert!(min_cands.contains(&i64::MAX));
  assert!(min_cands.iter().all(|&v| v != i64::MIN));
  assert!((-4_i32).shrink_candidates().contains(&0));
}

#[test]
fn bool_string_and_vec_shrink_candidates_are_simpler() {
  assert_eq!(true.shrink_candidates(), vec![false]);
  assert!(false.shrink_candidates().is_empty());

  assert!(String::new().shrink_candidates().is_empty());
  let s_cands = String::from("abcd").shrink_candidates();
  assert!(s_cands.contains(&String::new()));
  assert!(s_cands.contains(&String::from("ab")));
  assert!(s_cands.contains(&String::from("cd")));
  assert!(s_cands.iter().all(|c| c.len() < 4));

  assert!(Vec::<u8>::new().shrink_candidates().is_empty());
  let v_cands = vec![3_u8, 4_u8].shrink_candidates();
  assert!(v_cands.contains(&Vec::new()));
  assert!(v_cands.contains(&vec![3]));
  assert!(v_cands.contains(&vec![4]));
  assert!(v_cands.contains(&vec![0, 4]));
  assert!(v_cands.contains(&vec![3, 0]));

  assert!(Option::<u8>::None.shrink_candidates().is_empty());
  let opt_cands = Some(4_u8).shrink_candidates();
  assert_eq!(opt_cands[0], None);
  assert!(opt_cands.contains(&Some(0)));
  assert!(opt_cands.contains(&Some(2)));
}
