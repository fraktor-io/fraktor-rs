use quint_shards_domain::domain::{
  balanced_share, effective_shards, is_outlier, max_weight, outlier_count, over_sharded, total_weight, wall_floor,
};

#[test]
fn no_weights_need_one_shard_and_have_no_outlier() {
  assert_eq!(total_weight(&[]), 0);
  assert_eq!(max_weight(&[]), 0);
  assert_eq!(balanced_share(&[], 4, 4), 0);
  assert_eq!(wall_floor(&[], 4, 4), 0);
  assert_eq!(effective_shards(&[], 4), 1);
  assert_eq!(outlier_count(&[], 0), 0);
  assert!(over_sharded(&[], 2, 1));
  assert!(!over_sharded(&[], 1, 1));
}

#[test]
fn zero_weights_need_one_shard() {
  assert_eq!(effective_shards(&[0, 0, 0], 3), 1);
  assert_eq!(wall_floor(&[0, 0, 0], 2, 3), 0);
}

/// The CLI rejects zero shards and workers; the domain stays total and divides by 1 instead, so
/// `k_eff` is then the total over the heaviest item, not bounded by the item count.
#[test]
fn zero_divisors_count_as_one_and_never_panic() {
  assert_eq!(balanced_share(&[3, 4], 0, 2), 7);
  assert_eq!(balanced_share(&[3, 4], 2, 0), 7);
  assert_eq!(effective_shards(&[3, 4], 0), 7);
}

#[test]
fn sums_and_products_saturate_at_u64_max() {
  let weights = [u64::MAX, u64::MAX, 1];
  assert_eq!(total_weight(&weights), u64::MAX);
  assert_eq!(max_weight(&weights), u64::MAX);
  assert_eq!(balanced_share(&weights, u64::MAX, u64::MAX), 1);
  assert_eq!(wall_floor(&weights, 2, 2), u64::MAX);
  assert_eq!(effective_shards(&weights, u64::MAX), 1);
  assert_eq!(outlier_count(&weights, u64::MAX - 1), 2);
}

#[test]
fn an_item_is_an_outlier_only_above_the_budget() {
  assert!(is_outlier(5, 4));
  assert!(!is_outlier(4, 4));
  assert_eq!(outlier_count(&[5, 4, 3, 9], 4), 2);
}

#[test]
fn a_single_item_is_its_own_floor() {
  assert_eq!(total_weight(&[7]), 7);
  assert_eq!(wall_floor(&[7], 3, 2), 7);
  assert_eq!(effective_shards(&[7], 2), 1);
  assert!(over_sharded(&[7], 2, 2));
}

/// One heavy item caps the gain of more shards: past `k_eff` the floor stays at that item, and one
/// shard fewer than `k_eff` raises it.
#[test]
fn k_eff_is_the_fewest_shards_that_reach_the_heaviest_item() {
  let weights = [459, 100, 100, 100, 100, 100, 100];
  let k_eff = effective_shards(&weights, 1);
  assert_eq!(k_eff, 3);
  assert_eq!(wall_floor(&weights, k_eff, 1), 459);
  assert_eq!(wall_floor(&weights, k_eff + 5, 1), 459);
  assert!(wall_floor(&weights, k_eff - 1, 1) > 459);
  assert!(over_sharded(&weights, 4, 1));
  assert!(!over_sharded(&weights, 3, 1));
}
