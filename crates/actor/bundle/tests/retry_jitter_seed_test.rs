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

//! Checks that only the first boundary of a process seeds the retry jitter.

use core::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::pattern::{calculate_delay, seed_calculate_delay};

const SEEDS: [u64; 4] = [0, 1, 7, u64::MAX];

fn delays_after(seed: u64, make_boundary: bool) -> Vec<Duration> {
  seed_calculate_delay(seed);
  if make_boundary {
    drop(ChannelBoundary::new());
  }
  (0..8).map(|_| calculate_delay(3, Duration::from_millis(100), Duration::from_secs(60), 1.0)).collect()
}

#[test]
fn only_the_first_boundary_of_a_process_seeds_the_jitter() {
  let first = SEEDS[0];
  assert_ne!(delays_after(first, true), delays_after(first, false), "the first boundary seeds the jitter");

  for seed in SEEDS {
    assert_eq!(delays_after(seed, true), delays_after(seed, false), "a later boundary keeps the seed {seed}");
  }
}
