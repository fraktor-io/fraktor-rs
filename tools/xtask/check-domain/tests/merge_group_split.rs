// SPDX-License-Identifier: Apache-2.0
//! The split build for every number of shards that `MERGE_GROUP_TEST_SHARDS` may name.
use check_domain::merge_group_split::{
  place, split_verdict, Build, Placement, Shard, ShardCount, SplitBuild, SplitFacts, SplitVerdict, Suite,
};

fn shard(suite: Suite, count: ShardCount) -> u32 {
  match place(suite, count) {
    | Placement::Run(shard) => shard.number(),
    | Placement::Unsupported => 0,
  }
}

fn suites() -> impl Iterator<Item = Suite> {
  let hashed = (0..=u8::MAX).flat_map(|byte| [Suite::Named { bucket: byte }, Suite::Integration { slot: byte }]);
  [Suite::Lib, Suite::Held].into_iter().chain(hashed)
}

#[test]
fn only_four_numbers_of_shards_are_accepted() {
  let accepted: Vec<_> = (0..=1000).filter_map(ShardCount::of).collect();
  assert_eq!(accepted, ShardCount::ALL);
  assert_eq!(ShardCount::ALL.map(ShardCount::number), [2, 4, 8, 16]);
  assert_eq!(ShardCount::of(u32::MAX), None);
}

#[test]
fn a_shard_is_counted_from_one_to_the_number_of_shards() {
  for count in ShardCount::ALL {
    let last = count.number();
    let accepted: Vec<_> = (0..=20).filter_map(|number| Shard::of(number, count)).map(Shard::number).collect();
    assert_eq!(accepted, (1..=last).collect::<Vec<_>>());
    assert_eq!(Shard::of(1, count), Some(Shard::FIRST));
  }
}

#[test]
fn every_shard_of_every_count_takes_suites() {
  for count in ShardCount::ALL {
    let mut used: Vec<_> = suites().map(|suite| shard(suite, count)).collect();
    used.sort_unstable();
    used.dedup();
    assert_eq!(used, (1..=count.number()).collect::<Vec<_>>(), "{count:?}");
    assert_eq!(place(Suite::Other, count), Placement::Unsupported);
  }
}

#[test]
fn two_shards_divide_the_suites_as_before() {
  for suite in suites() {
    let expected = match suite {
      | Suite::Lib => 1,
      | Suite::Named { bucket } if bucket < 192 => 1,
      | _ => 2,
    };
    assert_eq!(shard(suite, ShardCount::Two), expected, "{suite:?}");
  }
}

/// `--test integration` in a shard with other names would need the same packages for all of them.
#[test]
fn integration_has_shards_of_its_own_from_four_shards_on() {
  for (count, first) in [(ShardCount::Four, 3), (ShardCount::Eight, 5), (ShardCount::Sixteen, 13)] {
    for suite in suites() {
      let own = matches!(suite, Suite::Integration { .. });
      assert_eq!(shard(suite, count) >= first, own, "{count:?} {suite:?}");
    }
  }
}

#[test]
fn a_difference_between_many_builds_is_counted_once() {
  let build = |units: &'static [&str]| Build { units, suites: units };
  let shards = [build(&["a", "x"]), build(&["b", "a"]), build(&["x"]), build(&["a", "c"])];
  let split = SplitBuild { today: build(&["a", "b", "c", "d", "e"]), shards: &shards, examples: &["d", "x"] };
  assert_eq!(split.missing().collect::<Vec<_>>(), [&"e"]);
  assert_eq!(split.extra().collect::<Vec<_>>(), [&"x"]);
  assert_eq!(split.built_twice().collect::<Vec<_>>(), [&"a", &"x"]);
  let facts = split.facts(0);
  assert_eq!(facts, SplitFacts { suites: 5, missing: 1, extra: 1, built_twice: 2, unsupported: 0 });
  assert_eq!(split_verdict(facts), SplitVerdict::Extra);
}
