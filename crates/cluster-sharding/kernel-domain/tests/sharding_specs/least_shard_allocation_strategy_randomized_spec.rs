// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use fraktor_cluster_sharding_kernel_domain::allocation::LeastShardAllocationStrategy;

use crate::support::{after_rebalance, counts, entries, Allocations, UP};

const WITHOUT_LIMITS: LeastShardAllocationStrategy = LeastShardAllocationStrategy::new(100_000, 1.0);
const ITERATIONS: usize = 10;

/// SplitMix64 with a fixed seed. Upstream seeds with the clock (`LeastShardAllocationStrategyRandomizedSpec.scala:63`).
struct Random(u64);

impl Random {
  fn below(&mut self, bound: usize) -> usize {
    self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut mixed = self.0;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((mixed ^ (mixed >> 31)) % bound as u64) as usize
  }
}

fn assert_balanced(
  strategy: LeastShardAllocationStrategy,
  random: &mut Random,
  max_regions: usize,
  max_shards: usize,
  max_rounds: usize,
) {
  for _ in 0..ITERATIONS {
    let regions = random.below(max_regions) + 1;
    let start: Allocations = (1..=regions)
      .map(|region| (1..=random.below(max_shards)).map(|shard| format!("R{region}-{shard:03}")).collect())
      .collect();
    let total: usize = counts(&start).iter().sum();
    let mut current = start;
    let mut steps = vec![counts(&current)];
    loop {
      let moved = strategy.rebalance(&entries(&current), &[UP], &[]);
      current = after_rebalance(&current, &moved);
      let after = counts(&current);
      assert_eq!(after.iter().sum::<usize>(), total);
      let difference = after.iter().max().unwrap_or(&0) - after.iter().min().unwrap_or(&0);
      steps.push(after);
      if difference <= 1 {
        break;
      }
      assert!(steps.len() <= max_rounds, "not balanced after {max_rounds} rounds: {steps:?}");
    }
  }
}

#[test]
fn rebalance_shards_with_max_5_regions_and_5_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(1), 5, 5, 2);
}

#[test]
fn rebalance_shards_with_max_5_regions_and_100_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(2), 5, 100, 2);
}

#[test]
fn rebalance_shards_with_max_20_regions_and_5_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(3), 20, 5, 2);
}

#[test]
fn rebalance_shards_with_max_20_regions_and_20_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(4), 20, 20, 2);
}

#[test]
fn rebalance_shards_with_max_20_regions_and_200_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(5), 20, 200, 5);
}

#[test]
fn rebalance_shards_with_max_100_regions_and_100_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(6), 100, 100, 5);
}

#[test]
fn rebalance_shards_with_max_100_regions_and_1000_shards() {
  assert_balanced(WITHOUT_LIMITS, &mut Random(7), 100, 1000, 5);
}

#[test]
fn rebalance_shards_with_max_20_regions_and_20_shards_and_limits() {
  let mut random = Random(8);
  let absolute = 3 + random.below(7) + 3;
  let relative = 0.05 + random.below(1000) as f64 / 1000.0 * 0.95;
  assert_balanced(LeastShardAllocationStrategy::new(absolute, relative), &mut random, 20, 20, 20);
}
