// SPDX-License-Identifier: Apache-2.0
//! The size of a matrix and the shard of each item.
use check_domain::matrix_plan::{
  assign, automatic, heaviest, load, size, total, weight, Cost, Item, MatrixSize, Setting, BUDGET, READY, RUNNERS,
};

fn items(weights: &[u64]) -> Vec<Item> {
  weights.iter().map(|&weight| Item { weight, shard: 0 }).collect()
}

fn shards(weights: &[u64], size: MatrixSize) -> Vec<u32> {
  let mut items = items(weights);
  assign(&mut items, size);
  items.iter().map(|item| item.shard).collect()
}

#[test]
fn a_part_takes_its_builds_and_the_longer_of_its_longest_test_and_its_pool() {
  let max = u64::MAX;
  for (base, longest, test, tests, expected) in [
    (0, 0, 0, 0, 0),
    (12, 7, 50, 0, 19),
    (71, 402, 146, 300, 509),
    (124, 138, 32, 324, 262),
    (0, 0, 181, 704, 1275),
    (5, 2, 50, 4, 7),
    (5, 2, 67, 3, 8),
    (0, 0, max, 100, max),
    (0, 0, max, 101, max),
    (0, 0, max, max, max),
    (0, 0, max, 1, max.div_ceil(100)),
    (max, 1, 0, 0, max),
    (1, max, 0, 0, max),
  ] {
    assert_eq!(weight(Cost { base, longest, test }, tests), expected, "{base} {longest} {test} {tests}");
  }
}

#[test]
fn a_variable_names_one_of_five_sizes() {
  let accepted: Vec<_> = (0..=1000).filter_map(|n| size(Setting::Shards(n), &[], BUDGET)).collect();
  assert_eq!(accepted, MatrixSize::ALL);
  assert_eq!(MatrixSize::ALL.map(MatrixSize::number), [1, 2, 4, 8, 16]);
  assert_eq!(size(Setting::Shards(u32::MAX), &[], BUDGET), None);
}

#[test]
fn without_a_variable_the_weights_give_the_size() {
  for (weights, expected) in [
    (vec![], 1),
    (vec![0, 0, 0], 1),
    (vec![540], 1),
    (vec![5000], 1),
    (vec![270, 270], 1),
    (vec![270, 271], 2),
    (vec![540; 3], 4),
    (vec![540; 5], 8),
    (vec![540; 9], 8),
    (vec![540; 100], 8),
    (vec![u64::MAX; 3], 1),
  ] {
    assert_eq!(
      size(Setting::Automatic, &items(&weights), BUDGET).map(MatrixSize::number),
      Some(expected),
      "{weights:?}"
    );
  }
}

#[test]
fn a_matrix_without_a_variable_leaves_runners_to_the_other_ready_pull_requests() {
  for count in 0..200 {
    let number = automatic(&items(&vec![1; count]), 0).number();
    assert!(number * READY <= RUNNERS, "{count} items: {number}");
    assert!(number as usize <= count.next_power_of_two(), "{count} items: {number}");
  }
}

#[test]
fn the_heaviest_item_goes_to_the_lightest_shard_first() {
  assert_eq!(shards(&[3, 9, 5, 5, 4], MatrixSize::Two), [2, 1, 2, 2, 1]);
  assert_eq!(shards(&[7, 7, 7], MatrixSize::Four), [1, 2, 3]);
  assert_eq!(shards(&[0, 0], MatrixSize::Two), [1, 1]);
  assert_eq!(shards(&[4, 2], MatrixSize::One), [1, 1]);
}

#[test]
fn an_earlier_assignment_does_not_count() {
  let mut items = [Item { weight: 1, shard: 9 }, Item { weight: 2, shard: 2 }];
  assign(&mut items, MatrixSize::Two);
  assert_eq!(items.map(|item| item.shard), [2, 1]);
}

#[test]
fn every_shard_gets_an_item_when_there_are_enough() {
  for size in MatrixSize::ALL {
    let mut items = items(&(1..=40).map(|n| n * 37 % 101 + 1).collect::<Vec<_>>());
    assign(&mut items, size);
    let loads: Vec<_> = (1..=size.number()).map(|shard| load(&items, shard)).collect();
    assert!(loads.iter().all(|&load| load > 0), "{loads:?}");
    assert_eq!(loads.iter().sum::<u64>(), total(&items));
    let spread = loads.iter().max().unwrap() - loads.iter().min().unwrap();
    assert!(spread <= heaviest(&items), "{loads:?}");
  }
}
