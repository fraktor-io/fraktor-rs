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

//! Unit tests for the scaled size of a thread pool.

use super::{scaled, scaled_pool_size};

use std::num;
use std::thread;
#[test]
fn the_processors_times_the_multiplier_round_up() {
  assert_eq!(scaled(4, 1, 1.5, 2000), 6);
  assert_eq!(scaled(3, 1, 1.5, 2000), 5);
}

#[test]
fn the_floor_and_the_ceiling_bound_the_size() {
  assert_eq!(scaled(4, 8, 1.0, 64), 8);
  assert_eq!(scaled(4, 1, 100.0, 64), 64);
}

#[test]
fn a_size_too_large_saturates_before_the_ceiling() {
  assert_eq!(scaled(4, 1, f64::MAX, 2000), 2000);
}

#[test]
fn the_size_reads_the_processors_of_this_machine() {
  let processors = thread::available_parallelism().map_or(1, num::NonZeroUsize::get);

  assert_eq!(scaled_pool_size(1, 1.5, 2000), scaled(processors, 1, 1.5, 2000));
  assert!(scaled_pool_size(1, 1.5, 2000) > processors, "ConsistencySpec relies on more threads than cores");
}

/// Pekko's `scaledPoolSize` (`ThreadPoolBuilder.scala:51-52`) in exact
/// arithmetic, for a multiplier of `quarters / 4`: the product rounded up, then
/// at least `floor`, then at most `ceiling`.
fn pekko_scaled(processors: usize, floor: usize, quarters: usize, ceiling: usize) -> usize {
  (processors * quarters).div_ceil(4).max(floor).min(ceiling)
}

const FLOORS: [usize; 6] = [0, 1, 2, 4, 8, 16];
const QUARTERS: [usize; 10] = [0, 1, 2, 3, 4, 5, 6, 8, 12, 16];
const CEILINGS: [usize; 7] = [1, 2, 4, 8, 16, 64, 2000];

#[test]
fn the_scaled_size_matches_pekko_for_every_processor_count_and_bound() {
  for processors in 1..=128 {
    for floor in FLOORS {
      for quarters in QUARTERS {
        for ceiling in CEILINGS {
          let multiplier = quarters as f64 / 4.0;
          assert_eq!(
            scaled(processors, floor, multiplier, ceiling),
            pekko_scaled(processors, floor, quarters, ceiling),
            "processors {processors}, floor {floor}, multiplier {multiplier}, ceiling {ceiling}"
          );
        }
      }
    }
  }
}

#[test]
fn scaled_pool_size_scales_the_processors_of_this_machine_for_every_bound() {
  let processors = thread::available_parallelism().map_or(1, num::NonZeroUsize::get);
  for floor in FLOORS {
    for quarters in QUARTERS {
      for ceiling in CEILINGS {
        let multiplier = quarters as f64 / 4.0;
        assert_eq!(
          scaled_pool_size(floor, multiplier, ceiling),
          pekko_scaled(processors, floor, quarters, ceiling),
          "{processors} processors, floor {floor}, multiplier {multiplier}, ceiling {ceiling}"
        );
      }
    }
  }
}
